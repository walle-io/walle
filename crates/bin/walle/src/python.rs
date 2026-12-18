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
use walle_python::runtime::Python;
use walle_python::step::{FunctionSpec, Pipeline, PyStep, Runtime, SourceTable, project_tables};
use walle_source_postgres::catalog::{PublishedTable, published_tables};
use walle_telemetry::PythonMetrics;

use crate::config::{Config, PipelineConfig, SpecialsConfig, UndeclaredConfig};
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
    let python = Python::start(venv).map_err(|e| format!("{}: {e}", venv.display()))?;
    let checker = Checker::new(&site_packages(venv)?)
        .map_err(|e| format!("cannot start the type checker: {e}"))?;
    Ok(Runtime::new(
        python,
        Arc::new(checker),
        PythonMetrics::new(meter),
    ))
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
    .map_err(|e| match catalog_error {
        Some(why) if why != NOT_READ => {
            format!("{e} (the source's catalog could not be read: {why})")
        }
        Some(_) => format!(
            "{e} (without --connect only the tables tables.include names exactly are known)"
        ),
        None => e.to_string(),
    })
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
/// start. Any error stops the start; nothing is left half loaded.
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
    load_selected(config, registry, meter, venv, &|_| true).await
}

/// `walle dev`: the step of pipeline `id` alone, loaded as [`load_all`] loads it; `None` when it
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
    let mut steps = load_selected(config, registry, meter, venv, &|p| p.id == id).await?;
    Ok(steps.remove(id))
}

/// Each pipeline's step, or why it did not load, by pipeline id.
pub type Loads = BTreeMap<String, Result<Arc<dyn PythonStep>, String>>;

/// Who loads: `walle run` for its workers (or `walle dev`), or an API-only process for its dry
/// runs (P15).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Loader {
    /// The first failure fails the load.
    Start,
    /// A failure leaves that pipeline out and the load goes on; the messages say `dry run: `.
    DryRuns,
}

impl Loader {
    fn prefix(self) -> &'static str {
        match self {
            Self::Start => "",
            Self::DryRuns => "dry run: ",
        }
    }
}

/// The steps of the pipelines `selected`, by pipeline id.
async fn load_selected(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    venv: PathBuf,
    selected: &Selected<'_>,
) -> Result<BTreeMap<String, Arc<dyn PythonStep>>, String> {
    // A `Start` load fails at its first failure: every load in it succeeded.
    load_each(config, registry, meter, venv, selected, Loader::Start)
        .await?
        .into_iter()
        .map(|(id, step)| step.map(|step| (id, step)))
        .collect()
}

/// The API's own steps in a process without workers (D5): every pipeline with functions,
/// each on its own, so one that fails to load is left out (its dry runs answer `503`) and the
/// process still starts (ruling P15). Loaded with no meter, so this process records none of the
/// pipelines' `walle.transform.*` series, which are the workers' (D11); its messages begin
/// `dry run: `, so they are not taken for the workers'.
pub async fn load_for_dry_runs(config: &Config, registry: &dyn SchemaRegistry) -> Loads {
    if !any(config) {
        return Loads::new();
    }
    match venv() {
        Ok(venv) => load_for_dry_runs_with(config, registry, venv).await,
        Err(e) => each_failed(config, &e),
    }
}

/// [`load_for_dry_runs`] with the interpreter's venv given.
pub(crate) async fn load_for_dry_runs_with(
    config: &Config,
    registry: &dyn SchemaRegistry,
    venv: PathBuf,
) -> Loads {
    use opentelemetry::metrics::MeterProvider as _;
    let meter = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
    load_each(config, registry, &meter, venv, &|_| true, Loader::DryRuns)
        .await
        .unwrap_or_else(|e| each_failed(config, &e))
}

/// Every pipeline with functions, failed with `why`.
fn each_failed(config: &Config, why: &str) -> Loads {
    config
        .pipelines
        .iter()
        .filter(|p| !p.functions.is_empty())
        .map(|p| (p.id.clone(), Err(why.to_owned())))
        .collect()
}

/// The steps of the pipelines `selected`, or why each did not load. `Err`: nothing could load
/// (the schema registry or the interpreter), or, for [`Loader::Start`], the first failure.
async fn load_each(
    config: &Config,
    registry: &dyn SchemaRegistry,
    meter: &Meter,
    venv: PathBuf,
    selected: &Selected<'_>,
    loader: Loader,
) -> Result<Loads, String> {
    if !config
        .pipelines
        .iter()
        .any(|p| !p.functions.is_empty() && selected(p))
    {
        return Ok(Loads::new());
    }
    let prefix = loader.prefix();
    let histories = histories(config, registry, selected).await?;
    let catalogs = catalogs(config, selected).await;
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
                if loader == Loader::Start {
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
        let mut runtime = start(&venv, &meter)?;
        runtime.log_prefix = prefix;
        let mut loads = Loads::new();
        for (index, tables, catalog_error) in inputs {
            let pipeline = &config.pipelines[index];
            let step = match load(&runtime, &config, index, tables, catalog_error.as_deref()) {
                Ok(step) => step,
                Err(e) if loader == Loader::Start => return Err(e),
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
                "{prefix}python functions loaded"
            );
            loads.insert(
                pipeline.id.clone(),
                Ok(Arc::new(step) as Arc<dyn PythonStep>),
            );
        }
        Ok(loads)
    })
    .await
    .map_err(|e| format!("loading the python functions panicked: {e}"))??;
    loads.extend(loaded);
    Ok(loads)
}

/// `walle check`: each pipeline's functions loaded as `walle run` loads them (the annotation
/// pass, ty, the import and a batch function's dry run). With `connect` the tables come from the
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
        let runtime = match venv.and_then(|venv| start(&venv, &meter)) {
            Ok(runtime) => runtime,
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
            out.push(
                match load(&runtime, &config, index, tables, catalog_error.as_deref()) {
                    Ok(step) => {
                        let reasons = step.degraded_reasons();
                        match reasons.is_empty() {
                            true => Finding::new(
                                &subject,
                                "functions",
                                Severity::Ok,
                                format!("{} loaded and type checked", names.join(", ")),
                            ),
                            false => Finding::new(
                                &subject,
                                "functions",
                                Severity::Warn,
                                format!(
                                    "{} loaded; {}{}",
                                    names.join(", "),
                                    reasons.join("; "),
                                    match catalog_error.as_deref() {
                                        Some(NOT_READ) => " (check with --connect to type them)",
                                        _ => "",
                                    }
                                ),
                            ),
                        }
                    }
                    Err(e) => Finding::new(&subject, "functions", Severity::Fail, e),
                },
            );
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

    /// `examples/walle-python.yaml`, its function file read from the repo.
    fn example() -> Config {
        let mut config = Config::load(&repo().join("examples/walle-python.yaml")).unwrap();
        config.pipelines[0].functions[0].path = repo().join("examples/functions/orders.py");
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
}
