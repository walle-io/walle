//! [`PyStep`]: a pipeline's Python functions as walle-core's [`PythonStep`], loaded and type
//! checked at start (P5) and checked again when a table they handle shows a new schema version
//! (P6).
//!
//! Loading a function ([`PyStep::load`]), in order: the annotation pass (its kind, its tables and,
//! for a per-change function, the row ops it declares, which must cover every row op unless its
//! `undeclared` is set, R6); ty over its source against its pipeline's source's generated types
//! module `walle_types.<source>` (R30: importing another source's types fails; any warning
//! fails, R13 and `no_type_check` included); the import; for a batch function a dry run on an
//! empty frame of each table's schema (R28); then [`Loaded::set_tables`]. Any failure fails the
//! load with `pipelines[i].functions[j] (<function>): <reason>`. A function one of whose tables
//! has no schema yet loads **unchecked**: no ty check and no dry run, reported degraded (the
//! gauge at 1 too) until the schema arrives.
//!
//! A function file is imported once per process, so it serves one source: a second pipeline of
//! another source naming the same file fails to load (copy the file instead). Two tables of the
//! pipeline's source that take one Python name fail the load as `pipelines[i].functions: ...`.
//!
//! A newer schema version, seen by [`PythonStep::declares`] on a change (or given to
//! [`PyStep::on_schema`]; an older one is ignored, so a lagging change never moves the verdict
//! back), regenerates the stubs and checks the functions of that table again,
//! on the step's own check thread, at most once per (function, its tables' versions). A failure
//! never stops the function (P6): it sets the gauge `walle.transform.typecheck.failed` to 1, the
//! degraded reason `function <name>: type check failed: <first diagnostic>`, and logs an ERROR
//! with every diagnostic at most once per [`ERROR_INTERVAL`] while it lasts. A check that passes
//! clears both.
//!
//! [`PythonStep::functions`], [`PythonStep::declares`] and [`PythonStep::degraded_reasons`]
//! answer from plain Rust data: they never block on a check and never take the interpreter
//! lock.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, mpsc};
use std::time::{Duration, Instant};

use opentelemetry::KeyValue;
use walle_core::schema::TableSchema;
use walle_core::{
    CallKind, Change, Declared, Op, PythonError, PythonFunction, PythonOutput, PythonStep,
    RouteField, Specials, Undeclared,
};
use walle_telemetry::PythonMetrics;

use crate::check::{self, Checker, OpSet, Severity};
use crate::runtime::{self, Loaded, PyCallError, PyOut, Python};
use crate::stubs::{self, TableStub};

/// The type check ERROR of a function whose types are stale is logged at most this often.
pub const ERROR_INTERVAL: Duration = Duration::from_secs(60);

/// The most verdicts one function caches (by its tables' versions); past it the cache starts
/// over.
const MAX_VERDICTS: usize = 256;

/// One function of a pipeline, as its config gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionSpec {
    /// The `.py` file.
    pub path: PathBuf,
    /// The function's name in it; also its metrics' `function` label.
    pub function: String,
    /// The longest one call may take.
    pub timeout: Duration,
    /// What a per-change function does with the row ops it does not declare (R6). `None`: it
    /// must declare every row op of its tables.
    pub undeclared: Option<Undeclared>,
    /// What a batch function does with ±infinity, NaN and 24:00 cells (R26); unused by a
    /// per-change function.
    pub specials: Specials,
}

/// One table the pipeline selects, with what walle knows of it at start.
#[derive(Debug, Clone, PartialEq)]
pub struct SourceTable {
    pub namespace: String,
    pub table: String,
    /// `REPLICA IDENTITY FULL`: before images hold the full row (from the source's catalog).
    pub full_identity: bool,
    /// Its latest schema: the schema registry's latest version, else one read from the source's
    /// catalog, projected by the pipeline's `columns` rules ([`project_tables`]). `None`: neither
    /// is known, or the rules cannot be applied to it, so a function of the table loads
    /// unchecked (P5, R35).
    pub schema: Option<Arc<TableSchema>>,
    /// Why the pipeline's `columns` rules cannot be applied to the table's latest schema, if they
    /// cannot (R35): the table has no schema, and its functions are degraded with this reason
    /// until a version the rules apply to arrives.
    pub unprojected: Option<String>,
}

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

/// Where a pipeline's tables and their schemas come from at load (P5): the tables the pipeline
/// selects, each with its latest schema if walle knows one, as its functions receive its
/// changes ([`project_tables`]).
pub trait SchemaSource {
    fn tables(&self) -> Vec<SourceTable>;
}

impl SchemaSource for Vec<SourceTable> {
    fn tables(&self) -> Vec<SourceTable> {
        self.clone()
    }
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

/// The pipeline whose functions [`PyStep::load`] loads.
#[derive(Debug, Clone, Copy)]
pub struct Pipeline<'a> {
    /// Its id: the `pipeline` label of its metrics and logs.
    pub id: &'a str,
    /// Its index in the config's `pipelines`, for errors.
    pub index: usize,
    /// Its source's id: its functions' types are `walle_types.<source>` ([`stubs::module_name`],
    /// R30).
    pub source: &'a str,
    /// Its `functions`, in order.
    pub functions: &'a [FunctionSpec],
}

/// Why a pipeline's functions could not be loaded.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// A function breaks the contract, fails its type check or dry run, or does not import.
    #[error("pipelines[{pipeline}].functions[{function}] ({name}): {reason}")]
    Function {
        pipeline: usize,
        function: usize,
        name: String,
        reason: String,
    },
    /// The pipeline's tables cannot be typed: two take one Python name (R30).
    #[error("pipelines[{pipeline}].functions: {reason}")]
    Types { pipeline: usize, reason: String },
    #[error("pipelines[{pipeline}]: cannot start the type check thread: {error}")]
    Thread {
        pipeline: usize,
        error: std::io::Error,
    },
}

/// A pipeline's Python functions (walle-core's [`PythonStep`]).
pub struct PyStep {
    inner: Arc<Inner>,
    /// [`PythonStep::functions`]' answer.
    listed: Vec<PythonFunction>,
    /// Wakes the check thread: a table showed a new schema version.
    wake: mpsc::Sender<()>,
}

struct Inner {
    pipeline: String,
    /// The pipeline's source's types module, `walle_types.<source>`.
    types_module: String,
    runtime: Runtime,
    functions: Vec<Function>,
    /// Every table the pipeline selects (stubs are generated for all of them), by namespace then
    /// table, with its schema as last seen.
    tables: RwLock<HashMap<String, HashMap<String, TableEntry>>>,
    /// One re-check at a time.
    rechecking: Mutex<()>,
}

#[derive(Clone)]
struct TableEntry {
    full_identity: bool,
    schema: Option<Arc<TableSchema>>,
    /// Why the `columns` rules cannot be applied to its latest schema (R35); cleared when a
    /// version they apply to is seen.
    unprojected: Option<String>,
}

struct Function {
    name: String,
    path: PathBuf,
    source: String,
    loaded: Loaded,
    /// The tables it handles, `(namespace, table)`, with the row ops it declares (every op for
    /// a batch function).
    tables: Vec<(String, String, OpSet)>,
    state: Mutex<State>,
    /// Its verdict is [`Verdict::Failed`]: a cheap test for the stale ERROR's reminder.
    stale: AtomicBool,
    last_error: Mutex<Option<Instant>>,
}

#[derive(Default)]
struct State {
    verdict: Verdict,
    /// The versions of its tables the verdict is for (`None`: no schema).
    evaluated: Vec<Option<u32>>,
    /// Verdicts by the versions of its tables.
    verdicts: HashMap<Vec<Option<u32>>, Verdict>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Verdict {
    #[default]
    Passed,
    /// The pipeline's `columns` rules cannot be applied to these tables' latest schemas
    /// (`<namespace>.<table>`, why), R35.
    Unprojected(Vec<(String, String)>),
    /// These tables (`<namespace>.<table>`) have no schema yet.
    Unchecked(Vec<String>),
    /// The diagnostics (or the dry run's error), each one line.
    Failed(Vec<String>),
}

/// The tables as last seen: the stubs to generate, the schemas and why the `columns` rules
/// cannot be applied to some (R35).
struct Snapshot {
    stubs: Vec<TableStub>,
    schemas: HashMap<(String, String), Option<Arc<TableSchema>>>,
    unprojected: HashMap<(String, String), String>,
}

impl Snapshot {
    fn schema(&self, namespace: &str, table: &str) -> Option<&Arc<TableSchema>> {
        self.schemas
            .get(&(namespace.to_owned(), table.to_owned()))
            .and_then(Option::as_ref)
    }
}

const ALL_OPS: OpSet = OpSet {
    insert: true,
    update: true,
    delete: true,
    read: true,
};

fn declares_op(ops: OpSet, op: Op) -> bool {
    match op {
        Op::Insert => ops.insert,
        Op::Update => ops.update,
        Op::Delete => ops.delete,
        Op::Read => ops.read,
        Op::Truncate | Op::Message => false,
    }
}

/// The row ops `ops` leaves out, by name.
fn missing_ops(ops: OpSet) -> Vec<&'static str> {
    [
        (ops.insert, "insert"),
        (ops.update, "update"),
        (ops.delete, "delete"),
        (ops.read, "read"),
    ]
    .into_iter()
    .filter(|(declared, _)| !declared)
    .map(|(_, name)| name)
    .collect()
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
        let mut tables: HashMap<String, HashMap<String, TableEntry>> = HashMap::new();
        for t in schemas.tables() {
            tables.entry(t.namespace).or_default().insert(
                t.table,
                TableEntry {
                    full_identity: t.full_identity,
                    schema: t.schema,
                    unprojected: t.unprojected,
                },
            );
        }
        let snapshot = snapshot(&tables);
        let types_module = stubs::module_name(pipeline.source);
        let module = stubs::generate(&snapshot.stubs).map_err(|reason| LoadError::Types {
            pipeline: pipeline.index,
            reason,
        })?;
        let mut functions = Vec::with_capacity(pipeline.functions.len());
        let mut listed = Vec::with_capacity(pipeline.functions.len());
        for (j, spec) in pipeline.functions.iter().enumerate() {
            let fail = |reason: String| LoadError::Function {
                pipeline: pipeline.index,
                function: j,
                name: spec.function.clone(),
                reason,
            };
            let (function, kind) =
                load_function(runtime, spec, &snapshot, &types_module, &module).map_err(fail)?;
            listed.push(PythonFunction {
                name: spec.function.clone(),
                timeout: spec.timeout,
                undeclared: spec.undeclared,
                kind,
            });
            functions.push(function);
        }
        let inner = Arc::new(Inner {
            pipeline: pipeline.id.to_owned(),
            types_module,
            runtime: runtime.clone(),
            functions,
            tables: RwLock::new(tables),
            rechecking: Mutex::new(()),
        });
        for f in &inner.functions {
            let verdict = lock(&f.state).verdict.clone();
            inner.publish(f, None, verdict);
        }
        let (wake, woken) = mpsc::channel::<()>();
        let thread = Arc::clone(&inner);
        std::thread::Builder::new()
            .name("walle-python-check".to_owned())
            .spawn(move || {
                while woken.recv().is_ok() {
                    // Coalesce: one re-check covers every version seen so far.
                    while woken.try_recv().is_ok() {}
                    thread.recheck();
                }
            })
            .map_err(|error| LoadError::Thread {
                pipeline: pipeline.index,
                error,
            })?;
        Ok(PyStep {
            inner,
            listed,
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
        if self.inner.observe(schema) {
            self.inner.recheck();
        }
    }
}

/// One function loaded and checked (the module docs' steps), with its first verdict: passed, or
/// unchecked when a table of it has no schema yet.
fn load_function(
    runtime: &Runtime,
    spec: &FunctionSpec,
    snapshot: &Snapshot,
    types_module: &str,
    module: &str,
) -> Result<(Function, CallKind), String> {
    let path = &spec.path;
    let source = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let (tables, kind) = match check::annotations(&source, &spec.function, module, types_module)? {
        check::FunctionKind::Change { tables } => (tables, CallKind::Change),
        check::FunctionKind::Batch { tables } => (
            tables.into_iter().map(|t| (t, ALL_OPS)).collect(),
            CallKind::Batch {
                specials: spec.specials,
            },
        ),
    };
    let tables = tables
        .into_iter()
        .map(|(name, ops)| {
            let (namespace, table) = split(&snapshot.stubs, &name)
                .ok_or_else(|| format!("{name} is not a table of the pipeline"))?;
            Ok((namespace, table, ops))
        })
        .collect::<Result<Vec<_>, String>>()?;
    if kind == CallKind::Change && spec.undeclared.is_none() {
        let missing: Vec<String> = tables
            .iter()
            .filter(|(_, _, ops)| *ops != ALL_OPS)
            .map(|(namespace, table, ops)| {
                format!("{} of {namespace}.{table}", missing_ops(*ops).join(", "))
            })
            .collect();
        if !missing.is_empty() {
            return Err(format!(
                "does not handle {}; declare them or set undeclared: pass | drop",
                missing.join(" and ")
            ));
        }
    }
    let unprojected = unprojected(&tables, snapshot);
    let unchecked = unchecked(&tables, snapshot);
    if unchecked.is_empty() {
        let diagnostics = type_check(&runtime.checker, &source, path, module, types_module);
        if !diagnostics.is_empty() {
            return Err(format!("type check failed: {}", diagnostics.join("; ")));
        }
    }
    // A file is imported once per process, binding its source's types then: it cannot serve a
    // second source (R30).
    claim_file(path, types_module)?;
    // Its top-level `from walle_types.<source> import ...` must resolve at import as it did
    // when checked.
    runtime.python.provide_types(types_module, module)?;
    let loaded = runtime
        .python
        .load(path, &spec.function)
        .map_err(|e| match e {
            runtime::LoadError::Import {
                traceback: Some(ref traceback),
                ..
            } => format!("{e}\n{traceback}"),
            e => e.to_string(),
        })?;
    let expected = match kind {
        CallKind::Change => runtime::FunctionKind::Transform,
        CallKind::Batch { .. } => runtime::FunctionKind::Batch,
    };
    if loaded.kind() != expected {
        return Err("its decorator at import is not the one its source shows".to_owned());
    }
    if unchecked.is_empty() {
        dry_run(&loaded, &tables, snapshot)?;
    }
    loaded.set_tables(&snapshot.stubs);
    let verdict = match (unprojected.is_empty(), unchecked.is_empty()) {
        (false, _) => Verdict::Unprojected(unprojected),
        (true, true) => Verdict::Passed,
        (true, false) => Verdict::Unchecked(unchecked),
    };
    let evaluated = versions(&tables, snapshot);
    let function = Function {
        name: spec.function.clone(),
        path: path.clone(),
        source,
        loaded,
        tables,
        state: Mutex::new(State {
            verdict: verdict.clone(),
            verdicts: HashMap::from([(evaluated.clone(), verdict)]),
            evaluated,
        }),
        stale: AtomicBool::new(false),
        last_error: Mutex::new(None),
    };
    Ok((function, kind))
}

/// `(namespace, table)` of the stub table `<namespace>.<table>` names.
fn split(stubs: &[TableStub], name: &str) -> Option<(String, String)> {
    stubs
        .iter()
        .find(|t| name == format!("{}.{}", t.namespace, t.table))
        .map(|t| (t.namespace.clone(), t.table.clone()))
}

/// The tables among `tables` the `columns` rules cannot be applied to, as `<namespace>.<table>`
/// with why (R35).
fn unprojected(tables: &[(String, String, OpSet)], snapshot: &Snapshot) -> Vec<(String, String)> {
    tables
        .iter()
        .filter_map(|(namespace, table, _)| {
            snapshot
                .unprojected
                .get(&(namespace.clone(), table.clone()))
                .map(|why| (format!("{namespace}.{table}"), why.clone()))
        })
        .collect()
}

/// The tables among `tables` that have no schema, as `<namespace>.<table>`.
fn unchecked(tables: &[(String, String, OpSet)], snapshot: &Snapshot) -> Vec<String> {
    tables
        .iter()
        .filter(|(namespace, table, _)| snapshot.schema(namespace, table).is_none())
        .map(|(namespace, table, _)| format!("{namespace}.{table}"))
        .collect()
}

fn versions(tables: &[(String, String, OpSet)], snapshot: &Snapshot) -> Vec<Option<u32>> {
    tables
        .iter()
        .map(|(namespace, table, _)| snapshot.schema(namespace, table).map(|s| s.version))
        .collect()
}

/// The types module each function file was imported with, by canonical path.
static FILE_TYPES: Mutex<BTreeMap<PathBuf, String>> = Mutex::new(BTreeMap::new());

/// Records that `path` is imported with `types_module`; an error if it already was with another
/// one (R30: functions of two sources need two files). The file is imported once per process,
/// so its names stay bound to the first source's types.
fn claim_file(path: &Path, types_module: &str) -> Result<(), String> {
    let canonical = std::fs::canonicalize(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut files = lock(&FILE_TYPES);
    match files.get(&canonical) {
        Some(other) if other != types_module => Err(format!(
            "{} already serves a pipeline of another source (with `{other}`); a function file \
             serves one source, so copy it for this pipeline's source (`{types_module}`)",
            path.display()
        )),
        Some(_) => Ok(()),
        None => {
            files.insert(canonical, types_module.to_owned());
            Ok(())
        }
    }
}

/// ty's diagnostics at warning or above, one line each (P5).
fn type_check(
    checker: &Checker,
    source: &str,
    path: &Path,
    module: &str,
    types_module: &str,
) -> Vec<String> {
    checker
        .check(source, &path.to_string_lossy(), module, types_module)
        .iter()
        .filter(|d| d.severity >= Severity::Warning)
        .map(ToString::to_string)
        .collect()
}

/// A batch function's dry run on each of its tables' schemas; nothing for a per-change one.
fn dry_run(
    loaded: &Loaded,
    tables: &[(String, String, OpSet)],
    snapshot: &Snapshot,
) -> Result<(), String> {
    if loaded.kind() != runtime::FunctionKind::Batch {
        return Ok(());
    }
    for (namespace, table, _) in tables {
        if let Some(schema) = snapshot.schema(namespace, table) {
            loaded
                .dry_run(schema)
                .map_err(|e| format!("dry run on {namespace}.{table}: {e}"))?;
        }
    }
    Ok(())
}

fn snapshot(tables: &HashMap<String, HashMap<String, TableEntry>>) -> Snapshot {
    // Sorted, so the stubs do not depend on the map's order.
    let sorted: BTreeMap<(&String, &String), &TableEntry> = tables
        .iter()
        .flat_map(|(namespace, tables)| tables.iter().map(move |(t, e)| ((namespace, t), e)))
        .collect();
    let stubs = sorted
        .iter()
        .map(|((namespace, table), entry)| TableStub {
            namespace: (*namespace).clone(),
            table: (*table).clone(),
            columns: entry
                .schema
                .as_ref()
                .map(|s| s.columns.clone())
                .unwrap_or_default(),
            full_identity: entry.full_identity,
        })
        .collect();
    let unprojected = sorted
        .iter()
        .filter_map(|((namespace, table), entry)| {
            let why = entry.unprojected.clone()?;
            Some((((*namespace).clone(), (*table).clone()), why))
        })
        .collect();
    let schemas = sorted
        .into_iter()
        .map(|((namespace, table), entry)| {
            ((namespace.clone(), table.clone()), entry.schema.clone())
        })
        .collect();
    Snapshot {
        stubs,
        schemas,
        unprojected,
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Inner {
    /// Records `schema` as its table's latest when it is newer than the one known (or the table
    /// had none); whether it was. An older version (a redelivered or lagging change) never
    /// replaces a newer one, so the verdict follows the table's latest schema and does not flap.
    fn observe(&self, schema: &Arc<TableSchema>) -> bool {
        let newer = |tables: &HashMap<String, HashMap<String, TableEntry>>| {
            tables
                .get(&schema.namespace)
                .and_then(|t| t.get(&schema.table))
                .is_some_and(|e| e.schema.as_ref().is_none_or(|s| schema.version > s.version))
        };
        // Not a table of the pipeline, or not newer: the common case, under the read lock.
        if !newer(&self.tables.read().unwrap_or_else(PoisonError::into_inner)) {
            return false;
        }
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        if !newer(&tables) {
            return false;
        }
        let entry = tables
            .get_mut(&schema.namespace)
            .and_then(|t| t.get_mut(&schema.table))
            .expect("a table of the pipeline");
        entry.schema = Some(Arc::clone(schema));
        // A version the `columns` rules apply to (changes reach the step projected): the
        // normal check takes over (R35).
        entry.unprojected = None;
        true
    }

    /// Checks again every function whose tables' versions changed since its last verdict (P6).
    /// Blocking; one at a time.
    fn recheck(&self) {
        let _one = lock(&self.rechecking);
        let snapshot = snapshot(&self.tables.read().unwrap_or_else(PoisonError::into_inner));
        let mut module: Option<Result<String, String>> = None;
        for f in &self.functions {
            let key = versions(&f.tables, &snapshot);
            let cached = {
                let state = lock(&f.state);
                if state.evaluated == key {
                    continue;
                }
                state.verdicts.get(&key).cloned()
            };
            let module = module.get_or_insert_with(|| stubs::generate(&snapshot.stubs));
            let verdict = cached.unwrap_or_else(|| match module {
                Ok(module) => self.evaluate(f, &snapshot, module),
                // Cannot happen (names depend on the table set, fixed at load): fail closed.
                Err(e) => Verdict::Failed(vec![e.clone()]),
            });
            f.loaded.set_tables(&snapshot.stubs);
            let previous = {
                let mut state = lock(&f.state);
                if state.verdicts.len() >= MAX_VERDICTS {
                    state.verdicts.clear();
                }
                state.verdicts.insert(key.clone(), verdict.clone());
                state.evaluated = key;
                std::mem::replace(&mut state.verdict, verdict.clone())
            };
            self.publish(f, Some(previous), verdict);
        }
    }

    /// `f`'s verdict against the stubs `module` of `snapshot`: the annotation pass, ty and, for
    /// a batch function, the dry runs.
    fn evaluate(&self, f: &Function, snapshot: &Snapshot, module: &str) -> Verdict {
        let unprojected = unprojected(&f.tables, snapshot);
        if !unprojected.is_empty() {
            return Verdict::Unprojected(unprojected);
        }
        let unchecked = unchecked(&f.tables, snapshot);
        if !unchecked.is_empty() {
            return Verdict::Unchecked(unchecked);
        }
        if let Err(e) = check::annotations(&f.source, &f.name, module, &self.types_module) {
            return Verdict::Failed(vec![e]);
        }
        let diagnostics = type_check(
            &self.runtime.checker,
            &f.source,
            &f.path,
            module,
            &self.types_module,
        );
        if !diagnostics.is_empty() {
            return Verdict::Failed(diagnostics);
        }
        match dry_run(&f.loaded, &f.tables, snapshot) {
            Ok(()) => Verdict::Passed,
            Err(e) => Verdict::Failed(vec![e]),
        }
    }

    /// Shows `f`'s new `verdict`: the gauge, the stale flag and the logs (`previous` is `None`
    /// at load).
    fn publish(&self, f: &Function, previous: Option<Verdict>, verdict: Verdict) {
        let failed = verdict != Verdict::Passed;
        self.runtime.metrics.typecheck_failed.record(
            i64::from(failed),
            &[
                KeyValue::new("pipeline", self.pipeline.clone()),
                KeyValue::new("function", f.name.clone()),
            ],
        );
        f.stale
            .store(matches!(verdict, Verdict::Failed(_)), Ordering::Relaxed);
        if previous.as_ref() == Some(&verdict) {
            return;
        }
        let prefix = self.runtime.log_prefix;
        match &verdict {
            Verdict::Passed => match previous {
                Some(Verdict::Failed(_)) => tracing::info!(
                    pipeline = %self.pipeline,
                    function = %f.name,
                    "{prefix}python function {} passes its type check again",
                    f.name
                ),
                Some(_) => tracing::info!(
                    pipeline = %self.pipeline,
                    function = %f.name,
                    "{prefix}python function {} passes its type check",
                    f.name
                ),
                None => {}
            },
            Verdict::Unchecked(tables) => tracing::warn!(
                pipeline = %self.pipeline,
                function = %f.name,
                "{prefix}python function {} is not type checked: no schema yet for {}; it is \
                 checked when the first change of each arrives",
                f.name,
                tables.join(", ")
            ),
            Verdict::Unprojected(tables) => {
                for (table, why) in tables {
                    tracing::error!(
                        pipeline = %self.pipeline,
                        function = %f.name,
                        table = %table,
                        "{prefix}python function {} is not type checked: the pipeline's columns rules \
                         cannot be applied to {table} ({why}); its changes fail at stage columns \
                         until a schema version they apply to arrives",
                        f.name
                    );
                }
            }
            Verdict::Failed(_) => self.log_stale(f),
        }
    }

    /// The stale function `f`'s ERROR with its diagnostics, unless one was logged less than an
    /// interval ago (a new failure too: at most one ERROR per interval).
    fn log_stale(&self, f: &Function) {
        {
            let mut last = lock(&f.last_error);
            if last.is_some_and(|t| t.elapsed() < self.runtime.error_interval) {
                return;
            }
            *last = Some(Instant::now());
        }
        let Verdict::Failed(diagnostics) = lock(&f.state).verdict.clone() else {
            return;
        };
        tracing::error!(
            pipeline = %self.pipeline,
            function = %f.name,
            diagnostics = %diagnostics.join("\n"),
            "{}python function {} fails its type check after a schema change; it keeps running \
             on its old types, and its runtime errors follow on_transform_error",
            self.runtime.log_prefix,
            f.name
        );
    }
}

impl Function {
    /// Its row ops for `(namespace, table)`, if it handles that table.
    fn ops(&self, namespace: &str, table: &str) -> Option<OpSet> {
        self.tables
            .iter()
            .find(|(n, t, _)| n == namespace && t == table)
            .map(|(_, _, ops)| *ops)
    }

    /// Its degraded reason, if it has one (`pipeline`: its pipeline's id).
    fn reason(&self, pipeline: &str) -> Option<String> {
        match &lock(&self.state).verdict {
            Verdict::Passed => None,
            Verdict::Unprojected(tables) => Some(format!(
                "pipeline {pipeline}, function {}: not type checked: {}",
                self.name,
                tables
                    .iter()
                    .map(|(table, why)| format!(
                        "the columns rules cannot be applied to {table}: {why}"
                    ))
                    .collect::<Vec<_>>()
                    .join("; ")
            )),
            Verdict::Unchecked(tables) => Some(format!(
                "function {}: not type checked: no schema yet for {}",
                self.name,
                tables.join(", ")
            )),
            Verdict::Failed(diagnostics) => Some(format!(
                "function {}: type check failed: {}",
                self.name,
                diagnostics.first().map_or("", String::as_str)
            )),
        }
    }
}

fn python_error(pipeline: &str, function: &str, e: PyCallError) -> PythonError {
    if let Some(traceback) = &e.traceback {
        tracing::warn!(
            pipeline = %pipeline,
            function = %function,
            "{}\n{traceback}",
            e.message
        );
    }
    PythonError { message: e.message }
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
        &self.listed
    }

    fn declares(&self, function: usize, change: &Change) -> Declared {
        if matches!(change.op, Op::Truncate | Op::Message) {
            return Declared::NotItsTable;
        }
        let f = &self.inner.functions[function];
        let Some(ops) = f.ops(&change.namespace, &change.table) else {
            return Declared::NotItsTable;
        };
        if let Some(schema) = &change.schema
            && self.inner.observe(schema)
        {
            // The check thread runs it; it is gone only when the step is.
            let _ = self.wake.send(());
        }
        if f.stale.load(Ordering::Relaxed) {
            self.inner.log_stale(f);
        }
        match declares_op(ops, change.op) {
            true => Declared::Yes,
            false => Declared::Undeclared,
        }
    }

    fn degraded_reasons(&self) -> Vec<String> {
        self.inner
            .functions
            .iter()
            .filter_map(|f| f.reason(&self.inner.pipeline))
            .collect()
    }

    fn call(
        &self,
        function: usize,
        change: &Change,
        route_fields: &[RouteField],
    ) -> Result<Vec<PythonOutput>, PythonError> {
        let f = &self.inner.functions[function];
        let schema = change.schema.as_ref().ok_or_else(|| PythonError {
            message: format!("{}: the change has no resolved schema", f.name),
        })?;
        f.loaded
            .call_change(change, schema, route_fields)
            .map(|outs| outs.into_iter().map(output).collect())
            .map_err(|e| python_error(&self.inner.pipeline, &f.name, e))
    }

    fn call_batch(
        &self,
        function: usize,
        changes: &[Change],
        _route_fields: &[RouteField],
    ) -> Result<Vec<Result<Vec<PythonOutput>, PythonError>>, PythonError> {
        let f = &self.inner.functions[function];
        let Some(first) = changes.first() else {
            return Ok(Vec::new());
        };
        let schema = first.schema.as_ref().ok_or_else(|| PythonError {
            message: format!("{}: the changes have no resolved schema", f.name),
        })?;
        // The frame is built with one schema: a change of another shape would be framed under
        // the wrong columns. The worker groups by shape; fail closed if a group ever mixes.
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
            return Err(PythonError {
                message: format!(
                    "{}: a batch call got changes of {}.{} with different schemas ({what}: \
                     [{}] in the first change's only, [{}] in another's only); refusing to \
                     frame them together",
                    f.name,
                    other.namespace,
                    other.table,
                    only(first, theirs),
                    only(theirs, first)
                ),
            });
        }
        let specials = match self.listed[function].kind {
            CallKind::Batch { specials } => specials,
            CallKind::Change => Specials::Reject,
        };
        let results = f
            .loaded
            .call_batch(changes, schema, specials)
            .map_err(|e| python_error(&self.inner.pipeline, &f.name, e))?;
        Ok(results
            .into_iter()
            .map(|r| {
                r.map(|outs| outs.into_iter().map(output).collect())
                    .map_err(|e| python_error(&self.inner.pipeline, &f.name, e))
            })
            .collect())
    }
}
