//! The pipelines' Python functions (`pipelines[].functions`, plan 16c), in a binary built with
//! the `python` feature: the process's interpreter and ty checker, the tables each pipeline's
//! functions are typed against, and the load of every pipeline's [`PyStep`].
//!
//! The interpreter starts with the venv at `WALLE_PYTHON_VENV` (`/opt/walle/venv` in the
//! `walle:<version>-python` image): its site-packages, which hold the walle SDK, are on
//! `sys.path` and on ty's search path. A pipeline's tables come from the schema registry's latest
//! version of each, else from a read-only catalog read of its source (as `walle types generate`
//! does); a table neither knows, but that `tables.include` names exactly, is listed without a
//! schema, so its functions load unchecked (P5). Pipelines load one at a time, on a blocking
//! thread, before any reader or worker starts: one failure stops the start. An API-only process
//! loads its dry runs' steps the same way ([`load_for_dry_runs`]), but a failure there leaves
//! that pipeline without dry runs and stops nothing (ruling P15).

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use opentelemetry::metrics::Meter;
use walle_core::preflight::{Finding, Severity};
use walle_core::schema::{SchemaRegistry, TableSchema};
use walle_core::{Position, PythonStep, SourceId, Specials, Undeclared};
use walle_python::check::Checker;
use walle_python::checks::{Checks, ERROR_INTERVAL, Report};
use walle_python::pool::step::{PoolOptions, PoolStep};
use walle_python::pool::supervisor::{ChildProc, ChildSpec};
use walle_python::runtime::Python;
use walle_python::step::{FunctionSpec, Pipeline, PyStep, Runtime, SourceTable, project_tables};
use walle_source_postgres::catalog::{PublishedTable, published_tables};
use walle_telemetry::{PoolMetrics, PythonMetrics};

use crate::config::{Config, PipelineConfig, PythonRuntime, SpecialsConfig, UndeclaredConfig};
use crate::system::{PoolRole, Purpose, SystemDb};

/// The venv the interpreter starts with.
pub const VENV_ENV: &str = "WALLE_PYTHON_VENV";

/// The longest the read of one source's catalog may take at load (connect included); past it
/// walle WARNs and types the functions from the schema registry only.
const CATALOG_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// What a catalog read that did not happen says (`walle check` without `--connect`).
const NOT_READ: &str = "not read without --connect";

/// A pipeline's functions as [`PyStep::load`] takes them.
pub fn specs(pipeline: &PipelineConfig) -> Vec<FunctionSpec> {
    pipeline
        .functions
        .iter()
        .map(|f| FunctionSpec {
            path: f.path.clone(),
            function: f.function.clone(),
            timeout: f.timeout,
            undeclared: f.undeclared.map(|u| match u {
                UndeclaredConfig::Pass => Undeclared::Pass,
                UndeclaredConfig::Drop => Undeclared::Drop,
            }),
            specials: match f.specials {
                SpecialsConfig::Reject => Specials::Reject,
                SpecialsConfig::Allow => Specials::Allow,
            },
        })
        .collect()
}

/// What walle says of a function that may set the Kafka record key (`Out.of(..., key=...)`).
pub const FUNCTION_REKEYS: &str = "may set the record key (Out key=): re-keying; partitioning \
     still follows the source key, so the order across source keys that share a new key is not \
     guaranteed";

/// The functions of `pipeline` that may set the record key (an SDK `Out`/`Out.of` call with
/// `key=` in the function, [`walle_python::check::sets_record_key`]), as `path:function`. A
/// file that cannot be read or parsed is left out: its load fails anyway.
fn rekeying(pipeline: &PipelineConfig) -> Vec<String> {
    pipeline
        .functions
        .iter()
        .filter(|f| {
            std::fs::read_to_string(&f.path).is_ok_and(|source| {
                walle_python::check::sets_record_key(&source, &f.function).unwrap_or(false)
            })
        })
        .map(|f| f.shown())
        .collect()
}

/// Whether any pipeline has functions.
pub fn any(config: &Config) -> bool {
    config.pipelines.iter().any(|p| !p.functions.is_empty())
}

/// The venv at `WALLE_PYTHON_VENV`.
pub fn venv() -> Result<PathBuf, String> {
    std::env::var_os(VENV_ENV)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| {
            format!(
                "{VENV_ENV} is not set: Python functions need a venv with the walle SDK \
                 (the walle:<version>-python image sets it)"
            )
        })
}

/// Starts the process's interpreter with `venv` and the checker over its site-packages.
/// Blocking (`import polars` and typeshed): call it on a blocking thread.
pub fn start(venv: &Path, meter: &Meter) -> Result<Runtime, String> {
    let python = start_python(venv)?;
    Ok(Runtime::new(
        python,
        checker(venv)?,
        PythonMetrics::new(meter),
    ))
}

/// Starts the process's interpreter with `venv`. Blocking (`import polars`).
fn start_python(venv: &Path) -> Result<Python, String> {
    Python::start(venv).map_err(|e| format!("{}: {e}", venv.display()))
}

/// The type checker over `venv`'s site-packages. Blocking (typeshed).
fn checker(venv: &Path) -> Result<Arc<Checker>, String> {
    let checker = Checker::new(&site_packages(venv)?)
        .map_err(|e| format!("cannot start the type checker: {e}"))?;
    Ok(Arc::new(checker))
}

/// The argument that makes walle a process pool's child (`walle python-worker`).
const WORKER_ARG: &str = "python-worker";

/// The binary a process pool's children run: walle itself.
fn worker_program() -> Result<PathBuf, String> {
    std::env::current_exe()
        .map_err(|e| format!("cannot find the walle binary for the python workers: {e}"))
}

/// How a load builds a process pool's step: a worker's (live) or a dry run's (lazy, W11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PoolKind {
    /// `walle run`'s workers: `pool.size` children, started by the workers' leases (`hold`),
    /// with the pool's metrics.
    Live,
    /// A dry run's (the API role's, or `walle dev`'s): one child, started by the first call and
    /// stopped after [`DRY_RUN_IDLE`] without one; no metrics and no kill counts (W11, D11).
    Lazy,
}

/// How long a dry run's pool keeps its child without a call (W11).
const DRY_RUN_IDLE: std::time::Duration = std::time::Duration::from_secs(300);

/// What one load's pipelines share, on its blocking thread: the type checker, the interpreter,
/// started only for the first `in_process` pipeline (a pool pipeline runs no user Python in this
/// process, W5), and what a pool's children are started with.
struct Loader {
    venv: PathBuf,
    /// The binary a pool's children run; `None`: [`worker_program`].
    program: Option<PathBuf>,
    checker: Arc<Checker>,
    metrics: PythonMetrics,
    /// The pool metrics of [`PoolKind::Live`] pools.
    pool_metrics: Option<PoolMetrics>,
    log_prefix: &'static str,
    /// `None` until an `in_process` pipeline needs it; its start's error is kept, not retried.
    runtime: Option<Result<Runtime, String>>,
}

impl Loader {
    /// Starts the type checker. Blocking.
    fn new(
        venv: PathBuf,
        program: Option<PathBuf>,
        meter: &Meter,
        live: bool,
        log_prefix: &'static str,
    ) -> Result<Loader, String> {
        Ok(Loader {
            checker: checker(&venv)?,
            venv,
            program,
            metrics: PythonMetrics::new(meter),
            pool_metrics: live.then(|| PoolMetrics::new(meter)),
            log_prefix,
            runtime: None,
        })
    }

    /// The interpreter's runtime, started at the first call. Blocking.
    fn runtime(&mut self) -> Result<&Runtime, String> {
        let runtime = self.runtime.get_or_insert_with(|| {
            let mut runtime = Runtime::new(
                start_python(&self.venv)?,
                Arc::clone(&self.checker),
                self.metrics.clone(),
            );
            runtime.log_prefix = self.log_prefix;
            Ok(runtime)
        });
        runtime.as_ref().map_err(Clone::clone)
    }

    /// Checks `config.pipelines[index]`'s functions with `tables` ([`Checks`]) and has one
    /// child of the pipeline import them, then stops it (W8): an import that fails fails the
    /// load with the message the in-process load gives. The parent imports nothing (W5).
    /// Blocking. The checks report nothing yet.
    fn check_pool(
        &self,
        config: &Config,
        index: usize,
        tables: Vec<SourceTable>,
        catalog_error: Option<&str>,
    ) -> Result<(Checks, ChildSpec), String> {
        let pipeline = &config.pipelines[index];
        let specs = specs(pipeline);
        let checks = Checks::load(
            &self.checker,
            Pipeline {
                id: &pipeline.id,
                index,
                source: &pipeline.source,
                functions: &specs,
            },
            &tables,
        )
        .map_err(|e| with_catalog_error(e.to_string(), catalog_error))?;
        let program = match &self.program {
            Some(program) => program.clone(),
            None => worker_program()?,
        };
        let spec = ChildSpec {
            program,
            args: vec![WORKER_ARG.into()],
            venv: self.venv.clone(),
            load: checks.load_spec(),
            pipeline: pipeline.id.clone(),
        };
        ChildProc::spawn(&spec)
            .map_err(|e| with_catalog_error(e, catalog_error))?
            .stop();
        Ok((checks, spec))
    }

    /// `config.pipelines[index]`'s step in a process pool ([`Loader::check_pool`], then a
    /// [`PoolStep`] of `kind`). Blocking. No child runs once it returns: a live pool's start
    /// with the workers' leases (`hold`), a lazy one's with its first call.
    fn load_pool(
        &self,
        config: &Config,
        index: usize,
        tables: Vec<SourceTable>,
        catalog_error: Option<&str>,
        kind: PoolKind,
    ) -> Result<PoolStep, String> {
        let (mut checks, spec) = self.check_pool(config, index, tables, catalog_error)?;
        checks.report(Report {
            metrics: self.metrics.clone(),
            error_interval: ERROR_INTERVAL,
            log_prefix: self.log_prefix,
        });
        let pool = config.pipelines[index].pool();
        let max_memory = pool.max_memory.map(|b| b.as_u64());
        let options = match kind {
            PoolKind::Live => PoolOptions {
                size: pool.size,
                max_memory,
                lazy_idle: None,
                metrics: self.pool_metrics.clone(),
            },
            PoolKind::Lazy => PoolOptions {
                size: 1,
                max_memory,
                lazy_idle: Some(DRY_RUN_IDLE),
                metrics: None,
            },
        };
        Ok(PoolStep::new(checks, spec, options))
    }

    /// `config.pipelines[index]`'s step, in process or in a process pool (`kind`), as its
    /// `python.runtime` says. Blocking.
    fn load_step(
        &mut self,
        config: &Config,
        index: usize,
        tables: Vec<SourceTable>,
        catalog_error: Option<&str>,
        kind: PoolKind,
    ) -> Result<Arc<dyn PythonStep>, String> {
        match config.pipelines[index].python_runtime() {
            PythonRuntime::InProcess => {
                let runtime = self.runtime()?;
                let step = load(runtime, config, index, tables, catalog_error)?;
                Ok(Arc::new(step))
            }
            PythonRuntime::ProcessPool => {
                let step = self.load_pool(config, index, tables, catalog_error, kind)?;
                Ok(Arc::new(step))
            }
        }
    }
}

/// `venv`'s site-packages, then the directories its `.pth` files add (an editable install's
/// sources), as the interpreter sees them.
fn site_packages(venv: &Path) -> Result<Vec<PathBuf>, String> {
    let lib = venv.join("lib");
    let site = std::fs::read_dir(&lib)
        .map_err(|e| format!("{}: {e}", lib.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("python3"))
        })
        .map(|p| p.join("site-packages"))
        .find(|p| p.is_dir())
        .ok_or_else(|| format!("no lib/python3.*/site-packages in {}", venv.display()))?;
    let mut paths = vec![site.clone()];
    let mut pth: Vec<PathBuf> = std::fs::read_dir(&site)
        .map_err(|e| format!("{}: {e}", site.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "pth"))
        .collect();
    pth.sort();
    for file in pth {
        let Ok(text) = std::fs::read_to_string(&file) else {
            continue;
        };
        for line in text.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') || line.starts_with("import") {
                continue;
            }
            let dir = site.join(line);
            if dir.is_dir() && !paths.contains(&dir) {
                paths.push(dir);
            }
        }
    }
    Ok(paths)
}

/// The tables `pipeline` selects, with what walle knows of each: the latest of `registered` (its
/// source's schema history), else its columns in `catalog` (version 0, so the first registered
/// version supersedes it, P6); `full_identity` from `catalog`. A table `tables.include` names
/// exactly that neither knows is listed without a schema (its functions load unchecked). Each
/// schema is projected by the pipeline's `columns` rules ([`project_tables`]), so the functions
/// are typed against the change as they receive it (T5).
pub fn source_tables(
    pipeline: &PipelineConfig,
    registered: Vec<TableSchema>,
    catalog: &Result<Vec<PublishedTable>, String>,
) -> Result<Vec<SourceTable>, String> {
    // The selection and the column rules, as `walle types generate` projects them.
    let selection = crate::types_cmd::pipeline_columns(pipeline)?;
    let source = SourceId(pipeline.source.clone());
    // The history is ordered by version: the last one per table is the latest.
    let mut tables: BTreeMap<(String, String), SourceTable> = BTreeMap::new();
    for schema in registered {
        if !selection.selects_table(&schema.namespace, &schema.table) {
            continue;
        }
        tables.insert(
            (schema.namespace.clone(), schema.table.clone()),
            SourceTable {
                namespace: schema.namespace.clone(),
                table: schema.table.clone(),
                full_identity: false,
                schema: Some(Arc::new(schema)),
                unprojected: None,
            },
        );
    }
    for published in catalog.iter().flatten() {
        if !selection.selects_table(&published.namespace, &published.table) {
            continue;
        }
        let entry = tables
            .entry((published.namespace.clone(), published.table.clone()))
            .or_insert_with(|| SourceTable {
                namespace: published.namespace.clone(),
                table: published.table.clone(),
                full_identity: false,
                schema: Some(Arc::new(TableSchema {
                    source_id: source.clone(),
                    namespace: published.namespace.clone(),
                    table: published.table.clone(),
                    version: 0,
                    columns: published.columns.clone(),
                    first_position: Position::postgres(0, 0),
                    last_position: Position::postgres(0, 0),
                })),
                unprojected: None,
            });
        entry.full_identity = published.full_identity;
    }
    for name in pipeline.tables.include.iter().flatten() {
        let Some((namespace, table)) = name.split_once('.') else {
            continue;
        };
        if name.contains(['*', '?', '[']) || !selection.selects_table(namespace, table) {
            continue;
        }
        tables
            .entry((namespace.to_owned(), table.to_owned()))
            .or_insert_with(|| SourceTable {
                namespace: namespace.to_owned(),
                table: table.to_owned(),
                full_identity: false,
                schema: None,
                unprojected: None,
            });
    }
    // A rule that cannot be applied to a table's schema leaves the table without one, so its
    // functions load unchecked and degraded (R35): never a reason not to start.
    Ok(project_tables(tables.into_values().collect(), &selection))
}

/// Loads `config.pipelines[index]`'s functions with `tables`. Blocking; one pipeline at a time
/// (imports are sequential). `catalog_error` is added to the error, since a table the catalog
/// would have listed is then unknown.
pub fn load(
    runtime: &Runtime,
    config: &Config,
    index: usize,
    tables: Vec<SourceTable>,
    catalog_error: Option<&str>,
) -> Result<PyStep, String> {
    let pipeline = &config.pipelines[index];
    let specs = specs(pipeline);
    PyStep::load(
        runtime,
        Pipeline {
            id: &pipeline.id,
            index,
            source: &pipeline.source,
            functions: &specs,
        },
        &tables,
    )
    .map_err(|e| with_catalog_error(e.to_string(), catalog_error))
}

/// A load error `e`, with why the source's catalog was not read, if it was not: a table the
/// catalog would have listed is then unknown.
fn with_catalog_error(e: String, catalog_error: Option<&str>) -> String {
    match catalog_error {
        Some(why) if why != NOT_READ => {
            format!("{e} (the source's catalog could not be read: {why})")
        }
        Some(_) => format!(
            "{e} (without --connect only the tables tables.include names exactly are known)"
        ),
        None => e,
    }
}

/// Which pipelines a load reads for.
type Selected<'a> = dyn Fn(&PipelineConfig) -> bool + Sync + 'a;

/// Every source's catalog that a pipeline `selected` with functions reads, by source id.
async fn catalogs(
    config: &Config,
    selected: &Selected<'_>,
) -> BTreeMap<String, Result<Vec<PublishedTable>, String>> {
    let mut out = BTreeMap::new();
    let used: HashSet<&str> = config
        .pipelines
        .iter()
        .filter(|p| !p.functions.is_empty() && selected(p))
        .map(|p| p.source.as_str())
        .collect();
    for source in config
        .sources
        .iter()
        .filter(|s| used.contains(s.id.as_str()))
    {
        let catalog = tokio::time::timeout(
            CATALOG_TIMEOUT,
            published_tables(&source.connection, &source.publication),
        )
        .await
        .unwrap_or_else(|_| Err(format!("timed out after {CATALOG_TIMEOUT:?}")));
        out.insert(source.id.clone(), catalog);
    }
    out
}

/// Every source's schema history that a pipeline `selected` with functions reads, by source id.
async fn histories(
    config: &Config,
    registry: &dyn SchemaRegistry,
    selected: &Selected<'_>,
) -> Result<BTreeMap<String, Vec<TableSchema>>, String> {
    let mut out = BTreeMap::new();
    for pipeline in config
        .pipelines
        .iter()
        .filter(|p| !p.functions.is_empty() && selected(p))
    {
        if out.contains_key(&pipeline.source) {
            continue;
        }
        let history = registry
            .history(&SourceId(pipeline.source.clone()))
            .await
            .map_err(|e| e.to_string())?;
        out.insert(pipeline.source.clone(), history);
    }
    Ok(out)
}

/// `walle run`: every pipeline's step, by pipeline id, loaded before the readers and workers
/// start. Any error stops the start; nothing is left half loaded. A `process_pool` pipeline's
/// step is a live [`PoolStep`], checked here and imported by one child that is then stopped
/// (W8); the interpreter starts in this process only for an `in_process` pipeline (W5).
pub async fn load_all(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
) -> Result<BTreeMap<String, Arc<dyn PythonStep>>, String> {
    if !any(config) {
        return Ok(BTreeMap::new());
    }
    load_all_with(config, registry, meter, venv()?).await
}

/// [`load_all`] with the interpreter's venv given.
pub(crate) async fn load_all_with(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    venv: PathBuf,
) -> Result<BTreeMap<String, Arc<dyn PythonStep>>, String> {
    let env = Env {
        venv,
        program: None,
    };
    load_selected(config, registry, meter, env, &|_| true, PoolKind::Live).await
}

/// [`load_all`] with the interpreter's venv and the pools' children's binary given: for tests,
/// whose binary is not walle.
#[cfg(test)]
pub(crate) async fn load_all_in(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    venv: PathBuf,
    program: PathBuf,
) -> Result<BTreeMap<String, Arc<dyn PythonStep>>, String> {
    let env = Env {
        venv,
        program: Some(program),
    };
    load_selected(config, registry, meter, env, &|_| true, PoolKind::Live).await
}

/// `walle dev`: the step of pipeline `id` alone, loaded as [`load_all`] loads it, but a
/// `process_pool` pipeline's is a dry run's pool (one child, no metrics, W11); `None` when it
/// has no functions.
pub async fn load_one(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    id: &str,
) -> Result<Option<Arc<dyn PythonStep>>, String> {
    let has_functions = |p: &PipelineConfig| p.id == id && !p.functions.is_empty();
    if !config.pipelines.iter().any(has_functions) {
        return Ok(None);
    }
    load_one_with(config, registry, meter, venv()?, id).await
}

/// [`load_one`] with the interpreter's venv given.
pub(crate) async fn load_one_with(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    venv: PathBuf,
    id: &str,
) -> Result<Option<Arc<dyn PythonStep>>, String> {
    let env = Env {
        venv,
        program: None,
    };
    let mut steps = load_selected(
        config,
        registry,
        meter,
        env,
        &|p| p.id == id,
        PoolKind::Lazy,
    )
    .await?;
    Ok(steps.remove(id))
}

/// Why a replay's step did not load.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReplayLoadError {
    /// A database that the load reads is away, so nothing is known of the functions.
    Away(String),
    /// The functions do not load.
    Failed(String),
}

/// The step of pipeline `id` for one replay of it, loaded as [`load_all`] loads the live one, but
/// apart from it: a `process_pool` pipeline's has children of its own. `None` when it has no
/// functions.
///
/// What a load reads is read once, here, so that an outage is told from functions that do not load.
/// Without the source's catalog they can still load from the registry's schemas; only when they do
/// not is the catalog missed.
pub(crate) async fn load_for_replay(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    id: &str,
) -> Result<Option<Arc<dyn PythonStep>>, ReplayLoadError> {
    load_for_replay_with(config, registry, meter, venv(), id).await
}

/// [`load_for_replay`] with the interpreter's venv given.
async fn load_for_replay_with(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    venv: Result<PathBuf, String>,
    id: &str,
) -> Result<Option<Arc<dyn PythonStep>>, ReplayLoadError> {
    let selected = |p: &PipelineConfig| p.id == id && !p.functions.is_empty();
    if !config.pipelines.iter().any(selected) {
        return Ok(None);
    }
    let histories = histories(config, registry, &selected)
        .await
        .map_err(|e| ReplayLoadError::Away(format!("reading the schemas: {e}")))?;
    let env = Env {
        venv: venv.map_err(ReplayLoadError::Failed)?,
        program: None,
    };
    let read = Read {
        histories,
        catalogs: catalogs(config, &selected).await,
    };
    let catalog_away = read.catalogs.values().any(Result::is_err);
    let mode = Mode::Start;
    let loads = load_read(config, read, meter, env, &selected, mode, PoolKind::Live).await;
    match loads.and_then(|mut loads| loads.remove(id).transpose()) {
        Ok(step) => Ok(step),
        Err(e) if catalog_away => Err(ReplayLoadError::Away(e)),
        Err(e) => Err(ReplayLoadError::Failed(e)),
    }
}

/// Each pipeline's step, or why it did not load, by pipeline id.
pub type Loads = BTreeMap<String, Result<Arc<dyn PythonStep>, String>>;

/// Who loads: `walle run` for its workers (or `walle dev`), or an API-only process for its dry
/// runs (P15).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// The first failure fails the load.
    Start,
    /// A failure leaves that pipeline out and the load goes on; the messages say `dry run: `.
    DryRuns,
}

impl Mode {
    fn prefix(self) -> &'static str {
        match self {
            Self::Start => "",
            Self::DryRuns => "dry run: ",
        }
    }
}

/// Where a load's Python runs: the interpreter's venv, and the binary a pool's children run
/// (`None`: this one, [`worker_program`]).
struct Env {
    venv: PathBuf,
    program: Option<PathBuf>,
}

/// The steps of the pipelines `selected`, by pipeline id; a pool pipeline's of `kind`.
async fn load_selected(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    env: Env,
    selected: &Selected<'_>,
    kind: PoolKind,
) -> Result<BTreeMap<String, Arc<dyn PythonStep>>, String> {
    // A `Start` load fails at its first failure: every load in it succeeded.
    load_each(config, registry, meter, env, selected, Mode::Start, kind)
        .await?
        .into_iter()
        .map(|(id, step)| step.map(|step| (id, step)))
        .collect()
}

/// The API's own steps in a process without workers (D5): every pipeline with functions,
/// each on its own, so one that fails to load is left out (its dry runs answer `503`) and the
/// process still starts (ruling P15). Loaded with no meter, so this process records none of the
/// pipelines' `walle.transform.*` series, which are the workers' (D11); its messages begin
/// `dry run: `, so they are not taken for the workers'. A `process_pool` pipeline's step is a
/// dry run's pool (one child, started by the first call; no metrics, W11).
pub async fn load_for_dry_runs(config: &Config, registry: &dyn SchemaRegistry) -> Loads {
    dry_runs_of(config, registry, &|_| true).await
}

/// The API's own steps for the `process_pool` pipelines in a process with workers: their dry
/// runs never share the workers' live pools (W11), as [`load_for_dry_runs`] loads them.
pub async fn load_pools_for_dry_runs(config: &Config, registry: &dyn SchemaRegistry) -> Loads {
    dry_runs_of(config, registry, &|p| {
        p.python_runtime() == PythonRuntime::ProcessPool
    })
    .await
}

/// [`load_for_dry_runs`] of the pipelines `selected`.
async fn dry_runs_of(
    config: &Config,
    registry: &dyn SchemaRegistry,
    selected: &Selected<'_>,
) -> Loads {
    if !config
        .pipelines
        .iter()
        .any(|p| !p.functions.is_empty() && selected(p))
    {
        return Loads::new();
    }
    match venv() {
        Ok(venv) => {
            let env = Env {
                venv,
                program: None,
            };
            dry_runs_in(config, registry, env, selected).await
        }
        Err(e) => each_failed(config, selected, &e),
    }
}

/// [`load_for_dry_runs`] with the interpreter's venv given.
#[cfg(test)]
pub(crate) async fn load_for_dry_runs_with(
    config: &Config,
    registry: &dyn SchemaRegistry,
    venv: PathBuf,
) -> Loads {
    let env = Env {
        venv,
        program: None,
    };
    dry_runs_in(config, registry, env, &|_| true).await
}

/// The dry runs' steps of the pipelines `selected`, loaded in `env`.
async fn dry_runs_in(
    config: &Config,
    registry: &dyn SchemaRegistry,
    env: Env,
    selected: &Selected<'_>,
) -> Loads {
    use opentelemetry::metrics::MeterProvider as _;
    let meter = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
    load_each(
        config,
        registry,
        &meter,
        env,
        selected,
        Mode::DryRuns,
        PoolKind::Lazy,
    )
    .await
    .unwrap_or_else(|e| each_failed(config, selected, &e))
}

/// Every pipeline `selected` with functions, failed with `why`.
fn each_failed(config: &Config, selected: &Selected<'_>, why: &str) -> Loads {
    config
        .pipelines
        .iter()
        .filter(|p| !p.functions.is_empty() && selected(p))
        .map(|p| (p.id.clone(), Err(why.to_owned())))
        .collect()
}

/// The steps of the pipelines `selected` (a pool pipeline's of `kind`), or why each did not
/// load. `Err`: nothing could load (the schema registry or the type checker), or, for
/// [`Mode::Start`], the first failure.
async fn load_each(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    env: Env,
    selected: &Selected<'_>,
    mode: Mode,
    kind: PoolKind,
) -> Result<Loads, String> {
    if !config
        .pipelines
        .iter()
        .any(|p| !p.functions.is_empty() && selected(p))
    {
        return Ok(Loads::new());
    }
    let read = Read {
        histories: histories(config, registry, selected).await?,
        catalogs: catalogs(config, selected).await,
    };
    load_read(config, read, meter, env, selected, mode, kind).await
}

/// What a load reads, by source id.
struct Read {
    /// From the schema registry.
    histories: BTreeMap<String, Vec<TableSchema>>,
    /// From the source, or why it could not be read.
    catalogs: BTreeMap<String, Result<Vec<PublishedTable>, String>>,
}

/// [`load_each`] with what it reads.
async fn load_read(
    config: &Config,
    read: Read,
    meter: &Meter,
    env: Env,
    selected: &Selected<'_>,
    mode: Mode,
    kind: PoolKind,
) -> Result<Loads, String> {
    let prefix = mode.prefix();
    let Read {
        histories,
        catalogs,
    } = read;
    let mut loads = Loads::new();
    let mut inputs = Vec::new();
    for (index, pipeline) in config.pipelines.iter().enumerate() {
        if pipeline.functions.is_empty() || !selected(pipeline) {
            continue;
        }
        let catalog = &catalogs[&pipeline.source];
        if let Err(why) = catalog {
            tracing::warn!(
                pipeline = %pipeline.id,
                "{prefix}cannot read the source's catalog ({why}); its functions are typed from \
                 the schema registry only"
            );
        }
        let registered = histories[&pipeline.source].clone();
        match source_tables(pipeline, registered, catalog) {
            Ok(tables) => inputs.push((index, tables, catalog.as_ref().err().cloned())),
            Err(e) => {
                let e = format!("pipeline {}: {e}", pipeline.id);
                if mode == Mode::Start {
                    return Err(e);
                }
                loads.insert(pipeline.id.clone(), Err(e));
            }
        }
    }
    if inputs.is_empty() {
        return Ok(loads);
    }
    let config = config.clone();
    let meter = meter.clone();
    let loaded = tokio::task::spawn_blocking(move || {
        let live = kind == PoolKind::Live;
        let mut loader = Loader::new(env.venv, env.program, &meter, live, prefix)?;
        let mut loads = Loads::new();
        for (index, tables, catalog_error) in inputs {
            let pipeline = &config.pipelines[index];
            let catalog_error = catalog_error.as_deref();
            let step = match loader.load_step(&config, index, tables, catalog_error, kind) {
                Ok(step) => step,
                Err(e) if mode == Mode::Start => return Err(e),
                Err(e) => {
                    loads.insert(pipeline.id.clone(), Err(e));
                    continue;
                }
            };
            for function in rekeying(pipeline) {
                tracing::warn!(pipeline = %pipeline.id, "{prefix}{function} {FUNCTION_REKEYS}");
            }
            tracing::info!(
                pipeline = %pipeline.id,
                functions = pipeline.functions.len(),
                runtime = ?pipeline.python_runtime(),
                "{prefix}python functions loaded"
            );
            loads.insert(pipeline.id.clone(), Ok(step));
        }
        Ok(loads)
    })
    .await
    .map_err(|e| format!("loading the python functions panicked: {e}"))??;
    loads.extend(loaded);
    Ok(loads)
}

/// `walle check`: each pipeline's functions loaded as `walle run` loads them (the annotation
/// pass, ty, the import and a batch function's dry run); a `process_pool` pipeline's import (and
/// dry runs) in one child of its own, as at start. With `connect` the tables come from the
/// schema registry and the source's catalog; without it only the tables `tables.include` names
/// exactly are known, without a schema, so the functions load unchecked (a warning).
pub async fn findings(config: &Config, connect: bool) -> Vec<Finding> {
    findings_with(config, connect, venv()).await
}

/// [`findings`] with the interpreter's venv given.
async fn findings_with(
    config: &Config,
    connect: bool,
    venv: Result<PathBuf, String>,
) -> Vec<Finding> {
    if !any(config) {
        return Vec::new();
    }
    let mut findings = Vec::new();
    let mut histories = BTreeMap::new();
    let mut catalogs = BTreeMap::new();
    if connect {
        let registry = match SystemDb::connect(config, Purpose::Cli).await {
            Ok(system) => system
                .schemas(PoolRole::Api)
                .await
                .map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        match registry {
            Ok(registry) => match self::histories(config, registry.as_ref(), &|_| true).await {
                Ok(h) => histories = h,
                Err(e) => findings.push(Finding::new(
                    "python",
                    "schemas",
                    Severity::Warn,
                    format!("cannot read the schema registry: {e}"),
                )),
            },
            Err(e) => findings.push(Finding::new(
                "python",
                "schemas",
                Severity::Warn,
                format!("cannot read the schema registry: {e}"),
            )),
        }
        catalogs = self::catalogs(config, &|_| true).await;
    }
    findings.extend(findings_from(config, &histories, &catalogs, venv).await);
    findings
}

/// What `walle check` finds of each pipeline's functions, with the schema `histories` and the
/// source `catalogs` read (a source missing from `catalogs` was not read).
async fn findings_from(
    config: &Config,
    histories: &BTreeMap<String, Vec<TableSchema>>,
    catalogs: &BTreeMap<String, Result<Vec<PublishedTable>, String>>,
    venv: Result<PathBuf, String>,
) -> Vec<Finding> {
    let env = venv.map(|venv| Env {
        venv,
        program: None,
    });
    findings_in(config, histories, catalogs, env).await
}

/// [`findings_from`] in `env`.
async fn findings_in(
    config: &Config,
    histories: &BTreeMap<String, Vec<TableSchema>>,
    catalogs: &BTreeMap<String, Result<Vec<PublishedTable>, String>>,
    env: Result<Env, String>,
) -> Vec<Finding> {
    let mut findings = Vec::new();
    let mut inputs = Vec::new();
    for (index, pipeline) in config.pipelines.iter().enumerate() {
        if pipeline.functions.is_empty() {
            continue;
        }
        let catalog = catalogs
            .get(&pipeline.source)
            .cloned()
            .unwrap_or_else(|| Err(NOT_READ.to_owned()));
        let registered = histories.get(&pipeline.source).cloned().unwrap_or_default();
        match source_tables(pipeline, registered, &catalog) {
            Ok(tables) => inputs.push((index, tables, catalog.err())),
            Err(e) => findings.push(Finding::new(
                &format!("pipeline {}", pipeline.id),
                "functions",
                Severity::Fail,
                e,
            )),
        }
    }
    let config = config.clone();
    let loaded = tokio::task::spawn_blocking(move || {
        let meter = opentelemetry::global::meter("walle-check");
        let loader = env.and_then(|env| Loader::new(env.venv, env.program, &meter, false, ""));
        let mut loader = match loader {
            Ok(loader) => loader,
            Err(e) => return vec![Finding::new("python", "runtime", Severity::Fail, e)],
        };
        let mut out = Vec::new();
        for (index, tables, catalog_error) in inputs {
            let pipeline = &config.pipelines[index];
            let subject = format!("pipeline {}", pipeline.id);
            let names: Vec<String> = pipeline.functions.iter().map(|f| f.shown()).collect();
            for function in rekeying(pipeline) {
                out.push(Finding::new(
                    &subject,
                    "functions",
                    Severity::Warn,
                    format!("{function} {FUNCTION_REKEYS}"),
                ));
            }
            let catalog_error = catalog_error.as_deref();
            // A pool pipeline is checked here and imported by one child, as at start (W8).
            let reasons = match pipeline.python_runtime() {
                PythonRuntime::InProcess => match loader.runtime() {
                    Ok(runtime) => load(runtime, &config, index, tables, catalog_error)
                        .map(|step| step.degraded_reasons()),
                    // The interpreter does not start: one failure, and no in-process load.
                    Err(e) => {
                        if !out.iter().any(|f: &Finding| f.subject == "python") {
                            out.push(Finding::new("python", "runtime", Severity::Fail, e));
                        }
                        continue;
                    }
                },
                PythonRuntime::ProcessPool => loader
                    .check_pool(&config, index, tables, catalog_error)
                    .map(|(checks, _)| checks.degraded_reasons()),
            };
            out.push(match reasons {
                Ok(reasons) if reasons.is_empty() => Finding::new(
                    &subject,
                    "functions",
                    Severity::Ok,
                    format!("{} loaded and type checked", names.join(", ")),
                ),
                Ok(reasons) => Finding::new(
                    &subject,
                    "functions",
                    Severity::Warn,
                    format!(
                        "{} loaded; {}{}",
                        names.join(", "),
                        reasons.join("; "),
                        match catalog_error {
                            Some(NOT_READ) => " (check with --connect to type them)",
                            _ => "",
                        }
                    ),
                ),
                Err(e) => Finding::new(&subject, "functions", Severity::Fail, e),
            });
        }
        out
    })
    .await
    .unwrap_or_else(|e| {
        vec![Finding::new(
            "python",
            "runtime",
            Severity::Fail,
            format!("loading the python functions panicked: {e}"),
        )]
    });
    findings.extend(loaded);
    findings
}

#[cfg(test)]
mod tests {
    use std::sync::OnceLock;

    use walle_core::schema::Column;

    use super::*;

    fn repo() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..")
    }

    /// The SDK's uv environment (`cd python/walle-sdk && uv sync --python 3.15`), as in
    /// walle-python's tests; `WALLE_PYTHON_VENV` overrides it.
    fn sdk_venv() -> PathBuf {
        venv().unwrap_or_else(|_| repo().join("python/walle-sdk/.venv"))
    }

    fn runtime() -> &'static Runtime {
        static RUNTIME: OnceLock<Runtime> = OnceLock::new();
        RUNTIME.get_or_init(|| {
            start(&sdk_venv(), &opentelemetry::global::meter("test")).expect("python starts")
        })
    }

    /// `examples/walle-python.yaml`, its function files read from the repo: both its pipelines,
    /// the in-process one first, then the process pool's.
    fn example_both() -> Config {
        let mut config = Config::load(&repo().join("examples/walle-python.yaml")).unwrap();
        for pipeline in &mut config.pipelines {
            pipeline.functions[0].path = repo().join("examples/functions/orders.py");
        }
        config
    }

    /// `examples/walle-python.yaml`'s in-process pipeline alone.
    fn example() -> Config {
        let mut config = example_both();
        config.pipelines.truncate(1);
        config
    }

    fn col(name: &str, type_name: &str, nullable: bool, key: Option<u16>) -> Column {
        Column {
            name: name.into(),
            type_name: type_name.into(),
            nullable,
            key_ordinal: key,
            source: serde_json::json!({}),
        }
    }

    fn schema(table: &str, version: u32, columns: Vec<Column>) -> TableSchema {
        TableSchema {
            source_id: SourceId::from("main"),
            namespace: "public".into(),
            table: table.into(),
            version,
            columns,
            first_position: Position::postgres(1, 0),
            last_position: Position::postgres(1, 0),
        }
    }

    fn published(table: &str, columns: Vec<Column>, full: bool) -> PublishedTable {
        PublishedTable {
            namespace: "public".into(),
            table: table.into(),
            columns,
            full_identity: full,
        }
    }

    /// Answers `history` as often as it is told to, then fails; nothing else is asked.
    struct Failing(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl SchemaRegistry for Failing {
        async fn register(
            &self,
            _: walle_core::schema::NewSchema,
        ) -> Result<walle_core::schema::Registered, walle_core::schema::SchemaError> {
            unreachable!("a load registers nothing")
        }

        async fn get(
            &self,
            _: &SourceId,
            _: &str,
            _: &str,
            _: u32,
        ) -> Result<Option<Arc<TableSchema>>, walle_core::schema::SchemaError> {
            unreachable!("a load reads histories")
        }

        async fn history(
            &self,
            _: &SourceId,
        ) -> Result<Vec<TableSchema>, walle_core::schema::SchemaError> {
            use std::sync::atomic::Ordering;
            if self.0.load(Ordering::SeqCst) == 0 {
                let away = std::io::Error::other("the system DB is away");
                return Err(walle_core::schema::SchemaError::Backend(Box::new(away)));
            }
            self.0.fetch_sub(1, Ordering::SeqCst);
            Ok(Vec::new())
        }

        async fn forget(
            &self,
            _: &SourceId,
            _: &str,
            _: &str,
        ) -> Result<u64, walle_core::schema::SchemaError> {
            unreachable!("a load forgets nothing")
        }
    }

    /// A replay's load tells an outage from functions that do not load, so that the replay waits
    /// for the one and fails for the other. The schemas are read once: nothing can go away between
    /// a check and the load.
    #[tokio::test]
    async fn a_replays_load_tells_an_outage_from_a_failure() {
        let meter = opentelemetry::global::meter("test");
        let mut config = example();
        config.pipelines[0].functions[0].path = "/no/such/file.py".into();
        config.sources[0].connection = "postgres://u@127.0.0.1:1/none".into();
        let id = config.pipelines[0].id.clone();
        let load = async |answers: usize, venv: Result<PathBuf, String>| {
            let registry = Failing(answers.into());
            let step = load_for_replay_with(&config, &registry, &meter, venv, &id).await;
            step.err().expect("nothing to load")
        };
        let ReplayLoadError::Away(why) = load(0, Ok(sdk_venv())).await else {
            panic!("the system DB is away");
        };
        assert!(why.contains("the system DB is away"), "{why}");
        // Read once, it does not matter that a second read would fail.
        assert_eq!(
            load(1, Err("no venv".into())).await,
            ReplayLoadError::Failed("no venv".into())
        );
        // Without the source's catalog nobody can tell whether it is the functions' fault.
        let ReplayLoadError::Away(why) = load(1, Ok(sdk_venv())).await else {
            panic!("the source is away");
        };
        assert!(!why.contains("the system DB is away"), "{why}");
    }

    /// A pipeline's tables: the registry's latest version first, else the catalog's columns
    /// (version 0), the catalog's identity, and an exactly named table neither knows without a
    /// schema. Tables the pipeline does not select are left out.
    #[test]
    fn source_tables_registry_then_catalog_then_named() {
        let mut config = example();
        config.pipelines[0].tables.include = Some(vec![
            "public.orders".into(),
            "public.items".into(),
            "public.later".into(),
            "audit.*".into(),
        ]);
        let id = || vec![col("id", "int8", false, Some(1))];
        let registered = vec![
            schema("orders", 1, id()),
            schema(
                "orders",
                2,
                [id(), vec![col("note", "text", true, None)]].concat(),
            ),
            schema("ignored", 1, id()),
        ];
        let catalog = Ok(vec![
            published("orders", id(), true),
            published("items", id(), false),
            published("other", id(), false),
        ]);
        let tables = source_tables(&config.pipelines[0], registered, &catalog).unwrap();
        let shown: Vec<(String, bool, Option<u32>, usize)> = tables
            .iter()
            .map(|t| {
                (
                    t.table.clone(),
                    t.full_identity,
                    t.schema.as_ref().map(|s| s.version),
                    t.schema.as_ref().map_or(0, |s| s.columns.len()),
                )
            })
            .collect();
        assert_eq!(
            shown,
            [
                ("items".to_owned(), false, Some(0), 1),
                ("later".to_owned(), false, None, 0),
                ("orders".to_owned(), true, Some(2), 2),
            ]
        );
        // Unreadable catalog: the registry and the exact names only.
        let tables = source_tables(&config.pipelines[0], Vec::new(), &Err("down".into())).unwrap();
        let names: Vec<&str> = tables.iter().map(|t| t.table.as_str()).collect();
        assert_eq!(names, ["items", "later", "orders"]);
        assert!(tables.iter().all(|t| t.schema.is_none()));
    }

    /// The tables' schemas are the ones the functions receive: through the pipeline's `columns`
    /// rules (T5), keeping the source's version, so a re-check on the next version compares like
    /// with like.
    #[test]
    fn source_tables_follow_the_columns_rules() {
        let mut config = example();
        config.pipelines[0].columns = vec![walle_transform::ColumnRule {
            tables: vec!["public.orders".into()],
            exclude: vec!["note".into()],
            rename: [("total".to_owned(), "amount".to_owned())].into(),
            ..Default::default()
        }];
        let orders = schema(
            "orders",
            3,
            vec![
                col("id", "int8", false, Some(1)),
                col("total", "numeric", true, None),
                col("note", "text", true, None),
            ],
        );
        let tables = source_tables(&config.pipelines[0], vec![orders], &Ok(Vec::new())).unwrap();
        let orders = tables
            .iter()
            .find(|t| t.table == "orders")
            .and_then(|t| t.schema.clone())
            .expect("orders has a schema");
        let names: Vec<&str> = orders.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "amount"]);
        assert_eq!(orders.version, 3);
    }

    /// The shipped example's function loads with its table's schema: the annotation pass, ty
    /// (no diagnostic), the import, with no degraded reason.
    #[test]
    fn example_function_type_checks() {
        let config = example();
        let orders = schema(
            "orders",
            1,
            vec![
                col("id", "int8", false, Some(1)),
                col("total", "numeric", true, None),
                col("note", "text", true, None),
            ],
        );
        let tables = source_tables(&config.pipelines[0], vec![orders], &Ok(Vec::new())).unwrap();
        let step = load(runtime(), &config, 0, tables, None).unwrap();
        assert_eq!(step.degraded_reasons(), Vec::<String>::new());
        assert_eq!(step.functions()[0].name, "tag_order");
    }

    /// A function with a type error fails its load, naming the pipeline, the function and ty's
    /// diagnostic.
    #[test]
    fn type_error_fails_the_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad_orders.py");
        let source = std::fs::read_to_string(repo().join("examples/functions/orders.py"))
            .unwrap()
            .replace("[walle.Out.of(change)]", "[walle.Out.of(change, key=1)]");
        std::fs::write(&path, source).unwrap();
        let mut config = example();
        config.pipelines[0].functions[0].path = path;
        let orders = schema("orders", 1, vec![col("id", "int8", false, Some(1))]);
        let tables = source_tables(&config.pipelines[0], vec![orders], &Ok(Vec::new())).unwrap();
        let Err(err) = load(runtime(), &config, 0, tables, None) else {
            panic!("a type error must fail the load");
        };
        assert!(
            err.starts_with("pipelines[0].functions[0] (tag_order): type check failed: "),
            "{err}"
        );
    }

    /// The T3 WARN names the functions whose body passes `key=` to `Out.of`, read from the
    /// function's AST (`walle_python::check::sets_record_key`).
    #[test]
    fn rekeying_names_functions_that_set_the_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("keyed.py");
        std::fs::write(
            &path,
            "import walle\n\n# walle.Out.of(c, key='x')\ndef plain(c):\n    return \
             [walle.Out.of(c)]\n\ndef keyed(c):\n    return [walle.Out.of(c, key='k')]\n",
        )
        .unwrap();
        let mut config = example();
        let mut function = config.pipelines[0].functions[0].clone();
        function.path = path;
        function.function = "plain".into();
        let mut keyed = function.clone();
        keyed.function = "keyed".into();
        config.pipelines[0].functions = vec![function, keyed];
        let names = rekeying(&config.pipelines[0]);
        assert_eq!(names.len(), 1, "{names:?}");
        assert!(names[0].ends_with("keyed.py:keyed"), "{names:?}");
    }

    /// `walle run`: every pipeline's functions load before the start; one failing pipeline
    /// fails the whole start, naming it. A source whose catalog cannot be read leaves the
    /// exactly named tables, unchecked.
    #[tokio::test]
    async fn load_all_fails_the_start_on_any_load_error() {
        let mut config = example();
        config.sources[0].connection = "postgres://u@127.0.0.1:1/app".into();
        let registry = walle_testkit::MemorySchemaRegistry::new();
        let meter = opentelemetry::global::meter("test");
        let steps = load_all_with(&config, &registry, &meter, sdk_venv())
            .await
            .unwrap();
        assert_eq!(steps.keys().collect::<Vec<_>>(), ["orders-to-stdout"]);
        assert_eq!(
            steps["orders-to-stdout"].degraded_reasons(),
            ["function tag_order: not type checked: no schema yet for public.orders"]
        );
        let mut second = config.pipelines[0].clone();
        second.id = "second".into();
        second.functions[0].path = repo().join("examples/functions/missing.py");
        config.pipelines.push(second);
        let Err(err) = load_all_with(&config, &registry, &meter, sdk_venv()).await else {
            panic!("a pipeline that fails to load must fail the start");
        };
        assert!(
            err.starts_with("pipelines[1].functions[0] (tag_order): "),
            "{err}"
        );
        assert!(
            err.contains("the source's catalog could not be read"),
            "{err}"
        );
    }

    /// R35: a `columns` rule that cannot be applied to a table's latest schema does not stop
    /// `walle run`: the pipeline loads degraded, with a reason naming the pipeline, the function,
    /// the table and the error; another pipeline loads checked. `walle check` reports it as a
    /// warning.
    #[tokio::test]
    async fn inapplicable_columns_rule_degrades_the_load() {
        use walle_core::schema::NewSchema;
        let mut config = example();
        config.sources[0].connection = "postgres://u@127.0.0.1:1/app".into();
        let mut masked = config.pipelines[0].clone();
        masked.id = "masked".into();
        masked.columns = vec![walle_transform::ColumnRule {
            tables: vec!["public.orders".into()],
            mask: [("ssn".to_owned(), walle_transform::MaskSpec::default())].into(),
            ..Default::default()
        }];
        config.pipelines.push(masked);
        let registry = walle_testkit::MemorySchemaRegistry::new();
        registry
            .register(NewSchema {
                source_id: SourceId::from("main"),
                namespace: "public".into(),
                table: "orders".into(),
                columns: vec![
                    col("id", "int8", false, Some(1)),
                    col("total", "numeric", true, None),
                    col("note", "text", true, None),
                ],
                first_position: Position::postgres(1, 0),
            })
            .await
            .unwrap();
        let meter = opentelemetry::global::meter("test");
        let steps = load_all_with(&config, &registry, &meter, sdk_venv())
            .await
            .expect("the start goes on");
        const REASON: &str = "pipeline masked, function tag_order: not type checked: the columns \
                              rules cannot be applied to public.orders: mask names column ssn, \
                              which public.orders does not have";
        assert_eq!(steps["masked"].degraded_reasons(), [REASON]);
        assert!(steps["orders-to-stdout"].degraded_reasons().is_empty());

        let histories = BTreeMap::from([(
            "main".to_owned(),
            registry.history(&SourceId::from("main")).await.unwrap(),
        )]);
        let catalogs = BTreeMap::from([("main".to_owned(), Ok(Vec::new()))]);
        let findings = findings_from(&config, &histories, &catalogs, Ok(sdk_venv())).await;
        let masked = findings
            .iter()
            .find(|f| f.subject == "pipeline masked")
            .expect("a finding for masked");
        assert_eq!(masked.severity, Severity::Warn, "{masked:?}");
        assert!(masked.message.contains(REASON), "{masked:?}");
        let plain = findings
            .iter()
            .find(|f| f.subject == "pipeline orders-to-stdout")
            .unwrap();
        assert_eq!(plain.severity, Severity::Ok, "{plain:?}");
    }

    /// `walle check` without `--connect` loads the example unchecked: a warning naming the
    /// function as `path:function`, never a failure.
    #[tokio::test]
    async fn check_loads_the_example_offline() {
        let config = example();
        let findings = findings_with(&config, false, Ok(sdk_venv())).await;
        let [finding] = &findings[..] else {
            panic!("{findings:?}");
        };
        assert_eq!(finding.subject, "pipeline orders-to-stdout");
        assert_eq!(finding.severity, Severity::Warn, "{finding:?}");
        assert!(
            finding.message.contains(
                "orders.py:tag_order loaded; function tag_order: not type \
                 checked: no schema yet for public.orders (check with --connect to type them)"
            ),
            "{finding:?}"
        );
        // No venv: one failure, before any load.
        let findings = findings_with(&config, false, Err("no venv".into())).await;
        assert_eq!(findings.len(), 1, "{findings:?}");
        assert_eq!(findings[0].severity, Severity::Fail);
    }

    /// The `walle` binary of this build, which a pool's children run (this test binary is not
    /// walle): `cargo test -p walle` builds it for the crate's integration tests, into the
    /// profile's directory, an ancestor of this binary's (whatever the build directory's layout).
    fn walle_bin() -> PathBuf {
        let exe = std::env::current_exe().unwrap();
        exe.ancestors()
            .skip(1)
            .map(|dir| dir.join("walle"))
            .find(|bin| bin.is_file())
            .unwrap_or_else(|| {
                panic!(
                    "no walle binary above {}: run `cargo test -p walle --features python` \
                     (not `--lib`, which does not build it)",
                    exe.display()
                )
            })
    }

    /// Runs `pipeline`'s functions in a process pool.
    fn pooled(pipeline: &mut PipelineConfig) {
        pipeline.python = Some(crate::config::PipelinePythonConfig {
            runtime: crate::config::PythonRuntime::ProcessPool,
            pool: None,
        });
    }

    /// `walle python-worker` is hidden from the help, and a child whose socket (its stdin) is
    /// closed exits at once (PL1).
    #[test]
    fn python_worker_is_hidden() {
        use clap::{CommandFactory, Parser};
        let help = crate::cli::Cli::command().render_long_help().to_string();
        assert!(!help.contains("python-worker"), "{help}");
        let cli = crate::cli::Cli::try_parse_from(["walle", "python-worker"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(crate::cli::Command::PythonWorker)
        ));
        // Its stdin is a socket whose other end is closed (PL2): it exits at once, with code 0
        // (PL1).
        let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
        drop(ours);
        let spawning = crate::test_spawn::spawning();
        let mut child = std::process::Command::new(walle_bin())
            .arg("python-worker")
            .stdin(std::process::Stdio::from(std::os::fd::OwnedFd::from(
                theirs,
            )))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        drop(spawning);
        let started = std::time::Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if started.elapsed() > std::time::Duration::from_secs(2) {
                child.kill().unwrap();
                panic!("walle python-worker did not exit within 2 s of a closed stdin");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        assert!(status.success(), "{status}");
    }

    /// W8: a pool pipeline whose file raises on import fails the start with the same message
    /// as in-process, read from its load child.
    #[tokio::test]
    #[expect(
        clippy::await_holding_lock,
        reason = "a test-only guard on a current-thread runtime, held while the load spawns a child"
    )]
    async fn load_all_pool_import_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raises_on_import.py");
        let source = std::fs::read_to_string(repo().join("examples/functions/orders.py")).unwrap();
        std::fs::write(
            &path,
            format!("{source}\nraise RuntimeError(\"boom at import\")\n"),
        )
        .unwrap();
        let mut config = example();
        config.sources[0].connection = "postgres://u@127.0.0.1:1/app".into();
        config.pipelines[0].functions[0].path = path;
        let registry = walle_testkit::MemorySchemaRegistry::new();
        let meter = opentelemetry::global::meter("test");
        let Err(in_process) = load_all_with(&config, &registry, &meter, sdk_venv()).await else {
            panic!("a file that raises on import must fail the start");
        };
        pooled(&mut config.pipelines[0]);
        let spawning = crate::test_spawn::spawning();
        let loaded = load_all_in(&config, &registry, &meter, sdk_venv(), walle_bin()).await;
        drop(spawning);
        let Err(err) = loaded else {
            panic!("a pool pipeline that raises on import must fail the start");
        };
        assert!(
            err.starts_with("pipelines[0].functions[0] (tag_order): "),
            "{err}"
        );
        assert!(err.contains("boom at import"), "{err}");
        assert_eq!(err, in_process);
    }

    /// `walle check` loads the shipped example's pool pipeline through one child of its own,
    /// with the in-process pipeline's finding.
    #[tokio::test]
    #[expect(
        clippy::await_holding_lock,
        reason = "a test-only guard on a current-thread runtime, held while the load spawns a child"
    )]
    async fn check_loads_the_example_pool_offline() {
        let config = example_both();
        assert_eq!(
            config.pipelines[1].python_runtime(),
            PythonRuntime::ProcessPool
        );
        let env = Env {
            venv: sdk_venv(),
            program: Some(walle_bin()),
        };
        let (histories, catalogs) = (BTreeMap::new(), BTreeMap::new());
        let spawning = crate::test_spawn::spawning();
        let findings = findings_in(&config, &histories, &catalogs, Ok(env)).await;
        drop(spawning);
        let [in_process, pooled] = &findings[..] else {
            panic!("{findings:?}");
        };
        assert_eq!(pooled.subject, "pipeline orders-pooled");
        assert_eq!(pooled.severity, Severity::Warn, "{pooled:?}");
        assert_eq!(pooled.message, in_process.message);
        // A pool pipeline whose child cannot start fails its check.
        let env = Env {
            venv: sdk_venv(),
            program: Some(repo().join("no-such-walle")),
        };
        let mut pool_only = config.clone();
        pool_only.pipelines.remove(0);
        let findings = findings_in(&pool_only, &histories, &catalogs, Ok(env)).await;
        assert_eq!(findings.len(), 1, "{findings:?}");
        assert_eq!(findings[0].severity, Severity::Fail, "{findings:?}");
        assert!(
            findings[0].message.contains("python worker: cannot start"),
            "{findings:?}"
        );
    }

    /// Body of `pool_pipeline_runs_no_python_in_parent`'s child process; a no-op in a normal run.
    #[tokio::test]
    async fn pool_only_parent() {
        if std::env::var_os("WALLE_POOL_ONLY_PARENT").is_none() {
            return;
        }
        assert!(!walle_python::runtime::started());
        let mut config = example();
        config.sources[0].connection = "postgres://u@127.0.0.1:1/app".into();
        pooled(&mut config.pipelines[0]);
        let registry = walle_testkit::MemorySchemaRegistry::new();
        let meter = opentelemetry::global::meter("test");
        let steps = load_all_in(&config, &registry, &meter, sdk_venv(), walle_bin())
            .await
            .unwrap();
        assert_eq!(steps.keys().collect::<Vec<_>>(), ["orders-to-stdout"]);
        assert_eq!(steps["orders-to-stdout"].functions()[0].name, "tag_order");
        assert!(
            !walle_python::runtime::started(),
            "a pool pipeline started the parent's interpreter"
        );
        drop(steps);
        // An in-process pipeline does start it: the probe above is not vacuous.
        config.pipelines[0].python = None;
        load_all_in(&config, &registry, &meter, sdk_venv(), walle_bin())
            .await
            .unwrap();
        assert!(walle_python::runtime::started());
    }

    /// W5: with only pool pipelines, `load_all` never starts the parent's interpreter. In a
    /// process of its own, since the interpreter is process-wide and other tests start it.
    #[test]
    fn pool_pipeline_runs_no_python_in_parent() {
        let spawning = crate::test_spawn::spawning();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["python::tests::pool_only_parent", "--exact", "--nocapture"])
            .env("WALLE_POOL_ONLY_PARENT", "1")
            .output()
            .unwrap();
        drop(spawning);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(stdout.contains("1 passed"), "{stdout}");
    }
}
