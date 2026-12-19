//! [`Checks`]: a pipeline's Python functions type checked at start (P5) and checked again when a
//! table they handle shows a new schema version (P6), without an interpreter (plan 16e W5). The
//! in-process `step::PyStep` is a `Checks` plus the functions it imports; a process pool's parent
//! holds only the `Checks`, and its children import the functions from [`Checks::load_spec`].
//!
//! Checking a function ([`Checks::load`]), in order: the annotation pass (its kind, its tables
//! and, for a per-change function, the row ops it declares, which must cover every row op unless
//! its `undeclared` is set, R6); ty over its source against its pipeline's source's generated
//! types module `walle_types.<source>` (R30: importing another source's types fails; any warning
//! fails, R13 and `no_type_check` included). Loading its calls then imports it and, for a batch
//! function, dry runs it on an empty frame of each table's schema (R28). Any failure fails the
//! load with `pipelines[i].functions[j] (<function>): <reason>`. A function one of whose tables
//! has no schema yet loads **unchecked**: no ty check and no dry run, reported degraded (the
//! gauge at 1 too) until the schema arrives.
//!
//! A function file is imported once per process, so it serves one source: a second pipeline of
//! another source naming the same file fails to load (copy the file instead). Two tables of the
//! pipeline's source that take one Python name fail the load as `pipelines[i].functions: ...`.
//!
//! A newer schema version, seen by [`Checks::declares`] on a change (or [`Checks::observe`]; an
//! older one is ignored, so a lagging change never moves the verdict back), regenerates the stubs
//! and checks the functions of that table again ([`Checks::recheck`]), at most once per
//! (function, its tables' versions). A failure never stops the function (P6): it sets the gauge
//! `walle.transform.typecheck.failed` to 1, the degraded reason
//! `function <name>: type check failed: <first diagnostic>`, and logs an ERROR with every
//! diagnostic at most once per [`ERROR_INTERVAL`] while it lasts. A check that passes clears both.
//!
//! [`Checks::functions`], [`Checks::declares`] and [`Checks::degraded_reasons`] answer from plain
//! Rust data: they never block on a check and never take the interpreter lock.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use opentelemetry::KeyValue;
use serde::{Deserialize, Serialize};
use walle_core::schema::TableSchema;
use walle_core::{CallKind, Change, Declared, Op, PythonFunction, Specials, Undeclared};
use walle_telemetry::PythonMetrics;

use crate::check::{self, Checker, OpSet, Severity};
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
    /// catalog, projected by the pipeline's `columns` rules (`step::project_tables`). `None`:
    /// neither is known, or the rules cannot be applied to it, so a function of the table loads
    /// unchecked (P5, R35).
    pub schema: Option<Arc<TableSchema>>,
    /// Why the pipeline's `columns` rules cannot be applied to the table's latest schema, if they
    /// cannot (R35): the table has no schema, and its functions are degraded with this reason
    /// until a version the rules apply to arrives.
    pub unprojected: Option<String>,
}

/// Where a pipeline's tables and their schemas come from at load (P5): the tables the pipeline
/// selects, each with its latest schema if walle knows one, as its functions receive its
/// changes (`step::project_tables`).
pub trait SchemaSource {
    fn tables(&self) -> Vec<SourceTable>;
}

impl SchemaSource for Vec<SourceTable> {
    fn tables(&self) -> Vec<SourceTable> {
        self.clone()
    }
}

/// The pipeline whose functions [`Checks::load`] (and `step::PyStep::load`) loads.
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

/// Where [`Checks`] shows its verdicts: the gauge and the logs.
#[derive(Clone)]
pub struct Report {
    pub metrics: PythonMetrics,
    /// How often a stale function's type check ERROR may be logged; [`ERROR_INTERVAL`].
    pub error_interval: Duration,
    /// Starts each type check message: empty for a worker's steps, `dry run: ` for the steps an
    /// API-only process loads for its dry runs, so they are not taken for the workers'.
    pub log_prefix: &'static str,
}

/// What a re-check gives the functions' calls ([`Checks::recheck`]'s `apply`): the regenerated
/// stubs, and the functions whose dry runs decide their verdicts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Regenerated {
    /// The pipeline's source's types module, `walle_types.<source>`.
    pub types_module: String,
    /// The regenerated module's source (empty if it cannot be generated, which cannot happen:
    /// names depend on the table set, fixed at load).
    pub stubs_source: String,
    /// Every table of the pipeline, for `Loaded::set_tables` on every function. A table's
    /// identity is fixed at load, so this sets what each function already has.
    pub tables: Vec<TableStub>,
    /// Every table schema known, as last seen.
    pub schemas: Vec<Arc<TableSchema>>,
    /// The functions (by index) that passed ty and are batch functions: each is dry run on its
    /// tables' schemas among `schemas`, and `apply` returns one result for each.
    pub dry_runs: Vec<usize>,
}

/// What a re-check's `apply` returns: `(function, its dry runs' result)` for each function of
/// [`Regenerated::dry_runs`].
pub type DryRuns = Vec<(usize, Result<(), String>)>;

/// What a process needs to import a pipeline's functions (`step::load_calls`): its child in a
/// process pool gets it over its socket.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LoadSpec {
    /// The pipeline's id.
    pub pipeline: String,
    /// Its index in the config's `pipelines`, for errors.
    pub index: usize,
    /// Its source's types module, `walle_types.<source>`.
    pub types_module: String,
    /// The types module's source, as the functions were checked against.
    pub stubs_source: String,
    /// Every table of the pipeline, for `Loaded::set_tables`.
    pub stubs: Vec<TableStub>,
    /// Its functions, in order.
    pub functions: Vec<FunctionLoad>,
}

/// One function of a [`LoadSpec`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunctionLoad {
    /// The `.py` file.
    pub path: PathBuf,
    /// The file's source as walle checked it: a process refuses to import the file if it holds
    /// anything else then (R9), so every process runs the checked code.
    pub source: String,
    /// The function's name in it.
    pub function: String,
    /// The API its source declares (with a batch function's specials): the decorator at import
    /// must match it.
    pub kind: CallKind,
    /// The tables it handles, `(namespace, table)`.
    pub tables: Vec<(String, String)>,
    /// The schemas a batch function is dry run on at load: its tables', when each has one;
    /// empty for a per-change function.
    pub dry_run: Vec<Arc<TableSchema>>,
}

/// A pipeline's functions' type checks: their names, paths, sources, tables and declared row
/// ops, kinds, the pipeline's tables as last seen, and each function's verdict (its stale and
/// degraded state). No interpreter: see the module docs.
pub struct Checks {
    pipeline: String,
    index: usize,
    /// The pipeline's source's types module, `walle_types.<source>`.
    types_module: String,
    /// The types module's source at load.
    module: String,
    checker: Arc<Checker>,
    /// `None` until [`Checks::report`]: verdicts set no gauge and log nothing.
    report: Option<Report>,
    functions: Vec<Function>,
    /// [`Checks::functions`]' answer.
    listed: Vec<PythonFunction>,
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

impl Checks {
    /// Checks `pipeline`'s functions, in order, with the tables and schemas `schemas` gives (see
    /// the module docs for the steps), and claims their files for its source. Blocking (ty):
    /// call it on a blocking thread. Its verdicts are shown once [`Checks::report`] is called.
    pub fn load(
        checker: &Arc<Checker>,
        pipeline: Pipeline<'_>,
        schemas: &dyn SchemaSource,
    ) -> Result<Checks, LoadError> {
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
                check_function(checker, spec, &snapshot, &types_module, &module).map_err(fail)?;
            listed.push(PythonFunction {
                name: spec.function.clone(),
                timeout: spec.timeout,
                undeclared: spec.undeclared,
                kind,
            });
            functions.push(function);
        }
        Ok(Checks {
            pipeline: pipeline.id.to_owned(),
            index: pipeline.index,
            types_module,
            module,
            checker: Arc::clone(checker),
            report: None,
            functions,
            listed,
            tables: RwLock::new(tables),
            rechecking: Mutex::new(()),
        })
    }

    /// The pipeline's id.
    pub fn pipeline(&self) -> &str {
        &self.pipeline
    }

    /// Shows the verdicts through `report` from now on, starting with each function's verdict
    /// at load: its gauge, and a WARN or ERROR if it is unchecked.
    pub fn report(&mut self, report: Report) {
        self.report = Some(report);
        for f in &self.functions {
            let verdict = lock(&f.state).verdict.clone();
            self.publish(f, None, verdict);
        }
    }

    /// The functions, in list order (walle-core's `PythonStep::functions`).
    pub fn functions(&self) -> &[PythonFunction] {
        &self.listed
    }

    /// Whether `function` takes `change` (walle-core's `PythonStep::declares`). A change that
    /// shows a newer schema version of its table records it ([`Checks::observe`]) and calls
    /// `on_newer`, which should run [`Checks::recheck`] off the calling thread.
    pub fn declares(&self, function: usize, change: &Change, on_newer: impl FnOnce()) -> Declared {
        if matches!(change.op, Op::Truncate | Op::Message) {
            return Declared::NotItsTable;
        }
        let f = &self.functions[function];
        let Some(ops) = f.ops(&change.namespace, &change.table) else {
            return Declared::NotItsTable;
        };
        if let Some(schema) = &change.schema
            && self.observe(schema)
        {
            on_newer();
        }
        if f.stale.load(Ordering::Relaxed) {
            self.log_stale(f);
        }
        match declares_op(ops, change.op) {
            true => Declared::Yes,
            false => Declared::Undeclared,
        }
    }

    /// Each degraded function's reason (walle-core's `PythonStep::degraded_reasons`).
    pub fn degraded_reasons(&self) -> Vec<String> {
        self.functions
            .iter()
            .filter_map(|f| f.reason(&self.pipeline))
            .collect()
    }

    /// What a process needs to import the functions ([`LoadSpec`]), with the tables as last
    /// seen.
    pub fn load_spec(&self) -> LoadSpec {
        let snapshot = snapshot(&self.tables.read().unwrap_or_else(PoisonError::into_inner));
        let stubs_source = stubs::generate(&snapshot.stubs).unwrap_or_else(|_| self.module.clone());
        let functions = self
            .functions
            .iter()
            .zip(&self.listed)
            .map(|(f, listed)| {
                let batch = matches!(listed.kind, CallKind::Batch { .. });
                let dry_run = match batch && unchecked(&f.tables, &snapshot).is_empty() {
                    true => f
                        .tables
                        .iter()
                        .filter_map(|(namespace, table, _)| snapshot.schema(namespace, table))
                        .cloned()
                        .collect(),
                    false => Vec::new(),
                };
                FunctionLoad {
                    path: f.path.clone(),
                    source: f.source.clone(),
                    function: f.name.clone(),
                    kind: listed.kind,
                    tables: f
                        .tables
                        .iter()
                        .map(|(namespace, table, _)| (namespace.clone(), table.clone()))
                        .collect(),
                    dry_run,
                }
            })
            .collect();
        LoadSpec {
            pipeline: self.pipeline.clone(),
            index: self.index,
            types_module: self.types_module.clone(),
            stubs_source,
            stubs: snapshot.stubs,
            functions,
        }
    }

    /// Records `schema` as its table's latest when it is newer than the one known (or the table
    /// had none); whether it was. An older version (a redelivered or lagging change) never
    /// replaces a newer one, so the verdict follows the table's latest schema and does not flap.
    pub fn observe(&self, schema: &Arc<TableSchema>) -> bool {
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

    /// Checks again every function whose tables' versions changed since its last verdict (P6):
    /// regenerates the stubs, runs ty, then calls `apply` with them ([`Regenerated`]), which
    /// sets the tables of the functions' calls and dry runs the batch functions that passed ty
    /// (`Regenerated::dry_runs`), returning `(function, result)` for each; then shows the
    /// verdicts. Nothing changed: `apply` is not called. Blocking; one at a time.
    pub fn recheck(&self, apply: &dyn Fn(&Regenerated) -> DryRuns) {
        let _one = lock(&self.rechecking);
        let snapshot = snapshot(&self.tables.read().unwrap_or_else(PoisonError::into_inner));
        let mut module: Option<Result<String, String>> = None;
        // Each changed function with its tables' versions and its verdict; `None`: its dry run
        // decides it.
        let mut changed = Vec::new();
        for (j, f) in self.functions.iter().enumerate() {
            let key = versions(&f.tables, &snapshot);
            let cached = {
                let state = lock(&f.state);
                if state.evaluated == key {
                    continue;
                }
                state.verdicts.get(&key).cloned()
            };
            let module = module.get_or_insert_with(|| stubs::generate(&snapshot.stubs));
            let verdict = match cached {
                Some(verdict) => Some(verdict),
                None => match module {
                    Ok(module) => self.evaluate(f, self.listed[j].kind, &snapshot, module),
                    // Cannot happen (names depend on the table set, fixed at load): fail closed.
                    Err(e) => Some(Verdict::Failed(vec![e.clone()])),
                },
            };
            changed.push((j, key, verdict));
        }
        let Some(module) = module else {
            return;
        };
        let regenerated = Regenerated {
            types_module: self.types_module.clone(),
            stubs_source: module.unwrap_or_default(),
            schemas: snapshot.schemas.values().flatten().cloned().collect(),
            dry_runs: changed
                .iter()
                .filter(|(_, _, verdict)| verdict.is_none())
                .map(|(j, _, _)| *j)
                .collect(),
            tables: snapshot.stubs,
        };
        let results = apply(&regenerated);
        for (j, key, verdict) in changed {
            let f = &self.functions[j];
            let verdict = verdict.unwrap_or_else(|| {
                match results.iter().find(|(i, _)| *i == j).map(|(_, r)| r) {
                    Some(Ok(())) => Verdict::Passed,
                    Some(Err(e)) => Verdict::Failed(vec![e.clone()]),
                    // `apply` must answer each dry run: fail closed.
                    None => Verdict::Failed(vec!["dry run: no result".to_owned()]),
                }
            });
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

    /// `f`'s verdict against the stubs `module` of `snapshot`: the annotation pass and ty;
    /// `None` when they pass for a batch function, whose dry runs then decide it.
    fn evaluate(
        &self,
        f: &Function,
        kind: CallKind,
        snapshot: &Snapshot,
        module: &str,
    ) -> Option<Verdict> {
        let unprojected = unprojected(&f.tables, snapshot);
        if !unprojected.is_empty() {
            return Some(Verdict::Unprojected(unprojected));
        }
        let unchecked = unchecked(&f.tables, snapshot);
        if !unchecked.is_empty() {
            return Some(Verdict::Unchecked(unchecked));
        }
        if let Err(e) = check::annotations(&f.source, &f.name, module, &self.types_module) {
            return Some(Verdict::Failed(vec![e]));
        }
        let diagnostics = type_check(
            &self.checker,
            &f.source,
            &f.path,
            module,
            &self.types_module,
        );
        if !diagnostics.is_empty() {
            return Some(Verdict::Failed(diagnostics));
        }
        match kind {
            CallKind::Change => Some(Verdict::Passed),
            CallKind::Batch { .. } => None,
        }
    }

    /// Shows `f`'s new `verdict`: the gauge, the stale flag and the logs (`previous` is `None`
    /// at load).
    fn publish(&self, f: &Function, previous: Option<Verdict>, verdict: Verdict) {
        let failed = verdict != Verdict::Passed;
        f.stale
            .store(matches!(verdict, Verdict::Failed(_)), Ordering::Relaxed);
        let Some(report) = &self.report else {
            return;
        };
        report.metrics.typecheck_failed.record(
            i64::from(failed),
            &[
                KeyValue::new("pipeline", self.pipeline.clone()),
                KeyValue::new("function", f.name.clone()),
            ],
        );
        if previous.as_ref() == Some(&verdict) {
            return;
        }
        let prefix = report.log_prefix;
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
        let Some(report) = &self.report else {
            return;
        };
        {
            let mut last = lock(&f.last_error);
            if last.is_some_and(|t| t.elapsed() < report.error_interval) {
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
            report.log_prefix,
            f.name
        );
    }
}

/// One function checked (the module docs' steps), with its first verdict: passed, or unchecked
/// when a table of it has no schema yet.
fn check_function(
    checker: &Checker,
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
        let diagnostics = type_check(checker, &source, path, module, types_module);
        if !diagnostics.is_empty() {
            return Err(format!("type check failed: {}", diagnostics.join("; ")));
        }
    }
    // A file is imported once per process, binding its source's types then: it cannot serve a
    // second source (R30).
    claim_file(path, types_module)?;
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
