//! The embedded CPython interpreter, the per-change API and the batch API (plan 16c, P10, P12 to
//! P15).
//!
//! One interpreter per process (GIL build, P1), started by [`Python::start`]. Every entry point is
//! synchronous and attaches to the interpreter for that one call only, so the lock is never held
//! between calls; the worker runs [`Loaded::call_change`] on a blocking thread (Task 6). Modules
//! are imported once per process, at load.

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use pyo3::Python as Interpreter;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyCapsule, PyDict, PyList, PyString, PyType};
use pyo3_arrow::PyTable;
use walle_core::schema::TableSchema;
use walle_core::{Change, Op, Route, RouteField, RouteKind, RouteValue, Specials};
use walle_transform::{Stage, TransformError};

use crate::arrow;
use crate::convert::{self, Plan, type_name};
use crate::stubs::TableStub;

/// The most derived output schemas one function caches; past it the cache starts over.
const MAX_PLANS: usize = 1024;

static INSERT: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static READ: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static UPDATE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DELETE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static OUT: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static BATCH: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DATA_FRAME: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static LAZY_FRAME: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static EXPORT: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

/// The site-packages the interpreter was started with.
/// Held across `start`'s check, isolation and set, so two concurrent starts cannot both isolate.
/// Taken before the interpreter lock, never inside it.
static VENV: Mutex<Option<PathBuf>> = Mutex::new(None);

/// Modules imported so far, by canonical path: each is imported once per process.
static MODULES: OnceLock<Mutex<HashMap<PathBuf, Py<PyModule>>>> = OnceLock::new();

/// Whether this process's interpreter was started ([`Python::start`] succeeded): a process
/// whose pipelines all run in process pools never starts it (plan 16e W5).
pub fn started() -> bool {
    VENV.lock().unwrap_or_else(|e| e.into_inner()).is_some()
}

/// The process's Python interpreter, started with a venv's site-packages on its path.
#[derive(Debug, Clone, Copy)]
pub struct Python {
    _started: (),
}

/// Why the interpreter could not start.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error("no site-packages at {expected} (is {venv} a Python {version} venv?)")]
    NoSitePackages {
        venv: PathBuf,
        expected: PathBuf,
        version: String,
    },
    #[error("python: {0}")]
    Python(String),
    #[error("the walle SDK (walle-sdk) cannot be imported: {0}")]
    Sdk(String),
}

/// Why a function could not be loaded.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error("{path}: {error}")]
    Read {
        path: PathBuf,
        error: std::io::Error,
    },
    #[error("{path}: the file name is not a Python module name")]
    ModuleName { path: PathBuf },
    #[error("{path}: the module name {name} is taken by {other}; rename the file")]
    NameClash {
        path: PathBuf,
        name: String,
        other: String,
    },
    #[error("{path}: import failed: {message}")]
    Import {
        path: PathBuf,
        message: String,
        traceback: Option<String>,
    },
    #[error("{path} has no function {function}")]
    Missing { path: PathBuf, function: String },
    #[error(
        "{function} in {path} is not a function decorated with @walle.transform or @walle.batch_transform"
    )]
    NotDecorated { path: PathBuf, function: String },
    #[error("python: {0}")]
    Python(String),
}

/// Which API a function implements: its decorator (P4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
    /// `@walle.transform`: one change in, a list of `Out`.
    Transform,
    /// `@walle.batch_transform`: a `Batch` in, a `LazyFrame` out.
    Batch,
}

/// A loaded function.
#[derive(Debug)]
pub struct Loaded {
    name: String,
    kind: FunctionKind,
    function: Py<PyAny>,
    plans: Mutex<Plans>,
    /// The (namespace, table)s with REPLICA IDENTITY FULL, from [`Loaded::set_tables`].
    full_identity: RwLock<HashSet<(String, String)>>,
}

/// One output of a per-change call (P14).
#[derive(Debug, Clone, PartialEq)]
pub struct PyOut {
    /// The change to deliver: the input's, with the output's `after` as its row, its schema the
    /// derived one when the columns changed, and `key` and `changed_cols` to match. Its
    /// `output_index` is the input's; the caller numbers a fan-out.
    pub change: Change,
    /// Route fields the output set directly; they win over the pipeline's `route` expression.
    pub route: Option<Route>,
    /// The Kafka record key the output set (re-keying, T3).
    pub key: Option<String>,
}

/// Why a per-change call failed. It fails the change at stage `python` under
/// `on_transform_error`; `message` never holds the traceback (P7).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct PyCallError {
    pub kind: PyCallErrorKind,
    /// `<function>: <ExceptionType>: <message>`, or `<function>: <what is wrong>`.
    pub message: String,
    /// The Python traceback of an exception, for the WARN log.
    pub traceback: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PyCallErrorKind {
    /// The function raised.
    Exception,
    /// The change could not be given to Python, or an output cannot be delivered (R14).
    Conversion,
}

impl From<PyCallError> for TransformError {
    fn from(e: PyCallError) -> Self {
        TransformError {
            stage: Stage::Python,
            message: e.message,
        }
    }
}

fn py_err(e: PyErr) -> String {
    e.to_string()
}

/// `<ExceptionType>: <message>` (or just the type when the message is empty), and the traceback.
fn exception(py: Interpreter<'_>, e: &PyErr) -> (String, Option<String>) {
    let ty = e
        .get_type(py)
        .name()
        .map_or_else(|_| "Exception".to_owned(), |n| n.to_string());
    let text = e
        .value(py)
        .str()
        .map_or_else(|_| "<unprintable>".to_owned(), |s| s.to_string());
    let summary = match text.is_empty() {
        true => ty,
        false => format!("{ty}: {text}"),
    };
    let traceback = py
        .import("traceback")
        .and_then(|tb| tb.call_method1("format_exception", (e.value(py),)))
        .and_then(|lines| lines.extract::<Vec<String>>())
        .map(|lines| lines.concat())
        .ok();
    (summary, traceback)
}

impl Python {
    /// Initialises the interpreter (once per process) and adds `venv`'s site-packages to
    /// `sys.path` (with its `.pth` files), then checks that the walle SDK imports.
    pub fn start(venv: &Path) -> Result<Python, StartError> {
        let mut started = VENV.lock().unwrap_or_else(|e| e.into_inner());
        Interpreter::initialize();
        Interpreter::attach(|py| -> Result<(), StartError> {
            let version: (u8, u8) = py
                .import("sys")
                .and_then(|sys| {
                    let info = sys.getattr("version_info")?;
                    Ok((
                        info.getattr("major")?.extract()?,
                        info.getattr("minor")?.extract()?,
                    ))
                })
                .map_err(|e| StartError::Python(py_err(e)))?;
            let version = format!("{}.{}", version.0, version.1);
            let site = venv
                .join("lib")
                .join(format!("python{version}"))
                .join("site-packages");
            if !site.is_dir() {
                return Err(StartError::NoSitePackages {
                    venv: venv.to_owned(),
                    expected: site,
                    version,
                });
            }
            if let Some(started) = started.as_ref() {
                return match started == &site {
                    true => Ok(()),
                    false => Err(StartError::Python(format!(
                        "already started with {}",
                        started.display()
                    ))),
                };
            }
            isolate(py, &site).map_err(|e| StartError::Python(py_err(e)))?;
            for (lock, name) in [
                (&INSERT, "Insert"),
                (&READ, "Read"),
                (&UPDATE, "Update"),
                (&DELETE, "Delete"),
            ] {
                lock.import(py, "walle.changes", name)
                    .map_err(|e| StartError::Sdk(py_err(e)))?;
            }
            OUT.import(py, "walle", "Out")
                .map_err(|e| StartError::Sdk(py_err(e)))?;
            convert::unchanged(py).map_err(|e| StartError::Sdk(py_err(e)))?;
            convert::json_null(py).map_err(|e| StartError::Sdk(py_err(e)))?;
            // Set only once everything succeeded, so a failed start can be retried.
            *started = Some(site);
            Ok(())
        })?;
        Ok(Python { _started: () })
    }

    /// Imports the module at `path` (once per process; its directory joins `sys.path` so it can
    /// import its siblings), finds `function` in it and reads its kind from its decorator.
    ///
    /// Call it sequentially (startup loads functions one at a time, Task 8): two concurrent
    /// first loads of one file could import it twice.
    pub fn load(&self, path: &Path, function: &str) -> Result<Loaded, LoadError> {
        let path = std::fs::canonicalize(path).map_err(|error| LoadError::Read {
            path: path.to_owned(),
            error,
        })?;
        Interpreter::attach(|py| {
            let module = module(py, &path)?;
            let module = module.bind(py);
            let missing = || LoadError::Missing {
                path: path.clone(),
                function: function.to_owned(),
            };
            let f = match module.hasattr(function) {
                Ok(true) => module.getattr(function).map_err(|_| missing())?,
                _ => return Err(missing()),
            };
            let not_decorated = || LoadError::NotDecorated {
                path: path.clone(),
                function: function.to_owned(),
            };
            if !f.is_callable() {
                return Err(not_decorated());
            }
            let kind: Option<String> = py
                .import("walle")
                .and_then(|w| w.call_method1("kind_of", (&f,)))
                .and_then(|k| k.extract())
                .map_err(|e| LoadError::Python(py_err(e)))?;
            let kind = match kind.as_deref() {
                Some("transform") => FunctionKind::Transform,
                Some("batch") => FunctionKind::Batch,
                _ => return Err(not_decorated()),
            };
            Ok(Loaded {
                name: function.to_owned(),
                kind,
                function: f.unbind(),
                plans: Mutex::new(Plans::default()),
                full_identity: RwLock::default(),
            })
        })
    }
}

impl Python {
    /// Makes `stubs` (one source's generated types) the module `module` (`walle_types.<source>`,
    /// R30) for the imports that follow, under a `walle_types` package walle owns, so a
    /// function's top-level `from walle_types.<source> import ...` resolves at import as it did
    /// when it was checked; both win over any `walle_types` on `sys.path`. Each source has its
    /// own module, so sources never share types. Names are bound at import, so a later call for
    /// the same source (another pipeline's tables) leaves modules imported before it unchanged.
    pub fn provide_types(&self, module: &str, stubs: &str) -> Result<(), String> {
        let Some(("walle_types", sub)) = module.split_once('.') else {
            return Err(format!("{module} is not a walle types module"));
        };
        Interpreter::attach(|py| {
            let modules = py.import("sys")?.getattr("modules")?;
            let builtins = py.import("builtins")?;
            let package = match modules.get_item("walle_types") {
                Ok(p) if p.hasattr("__walle_package__")? => p,
                _ => {
                    let p = PyModule::new(py, "walle_types")?;
                    p.setattr("__path__", PyList::empty(py))?;
                    p.setattr("__walle_package__", true)?;
                    modules.set_item("walle_types", &p)?;
                    p.into_any()
                }
            };
            let types = PyModule::new(py, module)?;
            let file = format!("walle_types/{sub}.py");
            types.setattr("__file__", &file)?;
            let code = builtins.getattr("compile")?.call1((stubs, &file, "exec"))?;
            builtins.getattr("exec")?.call1((code, types.dict()))?;
            modules.set_item(module, &types)?;
            package.setattr(sub, types)?;
            Ok(())
        })
        .map_err(|e: PyErr| format!("the generated {module} module: {e}"))
    }
}

/// Sets `sys.path` explicitly: the standard library, then `site` (with its `.pth` files). Entries
/// from `PYTHONPATH`, the user's site-packages and the interpreter's own site-packages are dropped,
/// so only the venv decides what imports. `sitecustomize`/`usercustomize` already ran during
/// initialisation (stopping that needs PyConfig, which takes unsafe code); the `-python` image
/// (Task 9) sets `PYTHONNOUSERSITE=1` and `PYTHONSAFEPATH=1` and ships no `sitecustomize`.
fn isolate(py: Interpreter<'_>, site: &Path) -> PyResult<()> {
    let scope = PyDict::new(py);
    scope.set_item("SITE", site.as_os_str())?;
    py.run(
        cr#"
import os, site, sys, sysconfig

def _isolate():
    paths = sysconfig.get_paths()
    std = {os.path.realpath(paths["stdlib"]), os.path.realpath(paths["platstdlib"])}
    base = os.path.realpath(sys.base_prefix)

    def keep(p):
        r = os.path.realpath(p)
        if "site-packages" in r.split(os.sep):
            return False
        return (
            r in std
            or (os.path.dirname(r) in std and os.path.basename(r) == "lib-dynload")
            or (r.endswith(".zip") and r.startswith(base))
        )

    sys.path[:] = [p for p in sys.path if keep(p)]
    site.ENABLE_USER_SITE = False
    site.addsitedir(SITE)

_isolate()
"#,
        Some(&scope),
        Some(&scope),
    )
}

/// The module at `path` (canonical), imported on first use under its file stem.
fn module(py: Interpreter<'_>, path: &Path) -> Result<Py<PyModule>, LoadError> {
    let modules = MODULES.get_or_init(Mutex::default);
    if let Some(m) = modules.lock().expect("modules lock").get(path) {
        return Ok(m.clone_ref(py));
    }
    let python = |e: PyErr| LoadError::Python(py_err(e));
    let name = path
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|_| path.extension().is_some_and(|e| e == "py"))
        .map(|s| PyString::new(py, s))
        .filter(|s| {
            s.call_method0("isidentifier")
                .and_then(|b| b.extract::<bool>())
                .unwrap_or(false)
        })
        .ok_or_else(|| LoadError::ModuleName {
            path: path.to_owned(),
        })?;
    let sys = py.import("sys").map_err(python)?;
    let util = py.import("importlib.util").map_err(python)?;
    // The module is registered under its plain name (so pickling, dataclasses and typing work),
    // which must not shadow or replace another module: refuse a name importable from elsewhere.
    let origin = util
        .call_method1("find_spec", (&name,))
        .and_then(|spec| match spec.is_none() {
            true => Ok(None),
            false => spec.getattr("origin")?.extract::<Option<String>>(),
        })
        .unwrap_or_else(|_| Some("another module".to_owned()));
    if let Some(origin) = origin
        && std::fs::canonicalize(&origin).ok().as_deref() != Some(path)
    {
        return Err(LoadError::NameClash {
            path: path.to_owned(),
            name: name.to_string(),
            other: origin,
        });
    }
    let dir = path.parent().unwrap_or(Path::new("/"));
    let sys_path = sys.getattr("path").map_err(python)?;
    if !sys_path.contains(dir.as_os_str()).map_err(python)? {
        sys_path
            .call_method1("append", (dir.as_os_str(),))
            .map_err(python)?;
    }
    let spec = util
        .call_method1("spec_from_file_location", (&name, path.as_os_str()))
        .map_err(python)?;
    let module = util
        .call_method1("module_from_spec", (&spec,))
        .map_err(python)?;
    let sys_modules = sys.getattr("modules").map_err(python)?;
    sys_modules.set_item(&name, &module).map_err(python)?;
    if let Err(e) = spec
        .getattr("loader")
        .and_then(|loader| loader.call_method1("exec_module", (&module,)))
    {
        let _ = sys_modules.del_item(&name);
        let (message, traceback) = exception(py, &e);
        return Err(LoadError::Import {
            path: path.to_owned(),
            message,
            traceback,
        });
    }
    let module = module
        .cast_into::<PyModule>()
        .map_err(|e| LoadError::Python(e.to_string()))?;
    let module = module.unbind();
    modules
        .lock()
        .expect("modules lock")
        .insert(path.to_owned(), module.clone_ref(py));
    Ok(module)
}

/// The plans of one column set, each with the input schema it was built for.
type PlansFor = Vec<(Arc<TableSchema>, Arc<Plan>)>;

/// Cached [`Plan`]s by output column names, then by input schema. A newer schema version of a
/// table evicts the plans of its older versions; at [`MAX_PLANS`] the cache starts over, so a
/// function that invents column names cannot grow it without bound.
#[derive(Debug, Default)]
struct Plans {
    by_names: HashMap<Vec<String>, PlansFor>,
    /// The newest schema version seen per (namespace, table).
    latest: HashMap<(String, String), u32>,
    len: usize,
}

impl Plans {
    fn get(&mut self, input: &Arc<TableSchema>, names: &[String]) -> Result<Arc<Plan>, String> {
        if let Some(plans) = self.by_names.get(names)
            && let Some((_, plan)) = plans
                .iter()
                .find(|(s, _)| Arc::ptr_eq(s, input) || **s == **input)
        {
            return Ok(Arc::clone(plan));
        }
        let plan = Arc::new(Plan::build(input, names)?);
        let table = (input.namespace.clone(), input.table.clone());
        let latest = self.latest.entry(table).or_insert(input.version);
        if input.version > *latest {
            *latest = input.version;
            self.evict(|s| {
                s.namespace == input.namespace
                    && s.table == input.table
                    && s.version < input.version
            });
        }
        if self.len >= MAX_PLANS {
            self.by_names.clear();
            self.len = 0;
        }
        self.len += 1;
        self.by_names
            .entry(names.to_vec())
            .or_default()
            .push((Arc::clone(input), Arc::clone(&plan)));
        Ok(plan)
    }

    fn evict(&mut self, superseded: impl Fn(&TableSchema) -> bool) {
        for plans in self.by_names.values_mut() {
            plans.retain(|(s, _)| !superseded(s));
        }
        self.by_names.retain(|_, plans| !plans.is_empty());
        self.len = self.by_names.values().map(Vec::len).sum();
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.len
    }
}

impl Loaded {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn kind(&self) -> FunctionKind {
        self.kind
    }

    /// The tables the function handles, as the stubs it was checked against were generated for
    /// them (Task 8 passes the same `TableStub`s it gives `stubs::generate`, and again when P6
    /// regenerates them). Their identity decides `before`, so it matches the stub types: the
    /// full row under REPLICA IDENTITY FULL, otherwise the key columns. A table not given is
    /// key-only, as the stubs type a table whose identity is unknown.
    pub fn set_tables(&self, tables: &[TableStub]) {
        let full = tables
            .iter()
            .filter(|t| t.full_identity)
            .map(|t| (t.namespace.clone(), t.table.clone()))
            .collect();
        *self
            .full_identity
            .write()
            .unwrap_or_else(|e| e.into_inner()) = full;
    }

    /// Calls the function with `change` (of the table `schema` describes) and returns its
    /// outputs, after checking each one (R14); an output's `route` may set only the sink's
    /// `route_fields`, each of its kind (R18). `[]` filters the change. Attached to the
    /// interpreter for this call only.
    pub fn call_change(
        &self,
        change: &Change,
        schema: &Arc<TableSchema>,
        route_fields: &[RouteField],
    ) -> Result<Vec<PyOut>, PyCallError> {
        let conversion = |message: String| PyCallError {
            kind: PyCallErrorKind::Conversion,
            message: format!("{}: {message}", self.name),
            traceback: None,
        };
        if self.kind != FunctionKind::Transform {
            return Err(conversion("not a per-change function".to_owned()));
        }
        Interpreter::attach(|py| {
            let lock = match change.op {
                Op::Insert => &INSERT,
                Op::Read => &READ,
                Op::Update => &UPDATE,
                Op::Delete => &DELETE,
                op @ (Op::Truncate | Op::Message) => {
                    return Err(conversion(format!(
                        "a {} change has no row for a per-change function",
                        serde_json::to_value(op)
                            .ok()
                            .and_then(|v| v.as_str().map(str::to_owned))
                            .unwrap_or_default()
                    )));
                }
            };
            let class = lock
                .get(py)
                .ok_or_else(|| conversion("the interpreter is not started".to_owned()))?
                .bind(py);
            let full = self
                .full_identity
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&(change.namespace.clone(), change.table.clone()));
            let input =
                convert::change_to_py(py, class, change, schema, full).map_err(conversion)?;
            let result = self.function.bind(py).call1((input,)).map_err(|e| {
                let (summary, traceback) = exception(py, &e);
                PyCallError {
                    kind: PyCallErrorKind::Exception,
                    message: format!("{}: {summary}", self.name),
                    traceback,
                }
            })?;
            self.outputs(py, class, change, schema, route_fields, &result)
                .map_err(conversion)
        })
    }

    /// The function's return value as checked outputs (R14).
    fn outputs(
        &self,
        py: Interpreter<'_>,
        class: &Bound<'_, PyType>,
        change: &Change,
        schema: &Arc<TableSchema>,
        route_fields: &[RouteField],
        result: &Bound<'_, PyAny>,
    ) -> Result<Vec<PyOut>, String> {
        let list = result
            .cast::<PyList>()
            .map_err(|_| format!("returned {}, not a list of walle.Out", type_name(result)))?;
        let out_class = OUT
            .get(py)
            .ok_or("the interpreter is not started")?
            .bind(py);
        let mut outputs = Vec::with_capacity(list.len());
        for (i, item) in list.iter().enumerate() {
            let out = self
                .output(class, out_class, change, schema, route_fields, &item)
                .map_err(|e| format!("output {i}: {e}"))?;
            outputs.push(out);
        }
        Ok(outputs)
    }

    fn output(
        &self,
        class: &Bound<'_, PyType>,
        out_class: &Bound<'_, PyType>,
        change: &Change,
        schema: &Arc<TableSchema>,
        route_fields: &[RouteField],
        item: &Bound<'_, PyAny>,
    ) -> Result<PyOut, String> {
        if !item.is_instance(out_class).map_err(py_err)? {
            return Err(format!("{} is not a walle.Out", type_name(item)));
        }
        let get = |field: &str| item.getattr(field).map_err(py_err);
        let of = get("change")?;
        if !of.get_type().is(class) {
            return Err(format!(
                "the output's change is {}, the input {}; an output cannot change the op",
                article(&type_name(&of)),
                article(&class.name().map_err(py_err)?.to_string())
            ));
        }
        let mut out = change.clone();
        out.schema = Some(Arc::clone(schema));
        let after = get("after")?;
        if change.op == Op::Delete {
            if !after.is_none() {
                return Err("a delete has no after image".to_owned());
            }
        } else if !after.is_none() {
            let dict = after
                .cast::<PyDict>()
                .map_err(|_| format!("after must be a dict, got {}", type_name(&after)))?;
            let mut names = Vec::with_capacity(dict.len());
            let mut values = Vec::with_capacity(dict.len());
            for (name, value) in dict.iter() {
                if !name.is_instance_of::<PyString>() {
                    return Err(format!(
                        "after has a column name of type {}, not str",
                        type_name(&name)
                    ));
                }
                names.push(name.extract::<String>().map_err(py_err)?);
                values.push(value);
            }
            let plan = self.plans.lock().expect("plans lock").get(schema, &names)?;
            let (row, key, changed) = plan.row(
                &names,
                &values,
                change.op == Op::Update,
                change.after.as_ref(),
            )?;
            out.after = Some(row);
            out.key = key;
            out.changed_cols = changed;
            out.before = change.before.as_ref().map(|b| plan.before(b));
            out.schema = Some(Arc::clone(&plan.schema));
        }
        Ok(PyOut {
            change: out,
            route: route(&get("route")?, route_fields)?,
            key: match get("key")? {
                k if k.is_none() => None,
                k if k.is_instance_of::<PyString>() => Some(k.extract().map_err(py_err)?),
                k => return Err(format!("key must be str, got {}", type_name(&k))),
            },
        })
    }
}

impl Loaded {
    /// Calls the batch function once with `changes` (all of `schema`'s table) as one frame (P4,
    /// P15) and returns, per change in order, its outputs or why it alone failed: its row was
    /// rejected before the call (`specials`, R26, or a value no frame can hold), or an output row
    /// of it is invalid (R14). Outputs are in frame order per change (P4a): several rows of one
    /// `_walle_row` are a fan-out, none filters it. A frame the function broke (a dropped meta
    /// column, a table column of the wrong dtype, not a `LazyFrame`) fails every change in it.
    ///
    /// `Err`: the function raised, while called or while its frame was collected, or an output
    /// row cannot be traced to its input (a bad `_walle_row`). The caller bisects (R27).
    /// Attached to the interpreter for this call only.
    pub fn call_batch(
        &self,
        changes: &[Change],
        schema: &Arc<TableSchema>,
        specials: Specials,
    ) -> Result<Vec<Result<Vec<PyOut>, PyCallError>>, PyCallError> {
        let conversion = |message: String| PyCallError {
            kind: PyCallErrorKind::Conversion,
            message: format!("{}: {message}", self.name),
            traceback: None,
        };
        if self.kind != FunctionKind::Batch {
            return Err(conversion("not a batch function".to_owned()));
        }
        let frame = arrow::to_frame(changes, schema, specials == Specials::Allow);
        let finish = |results: Vec<Result<Vec<Change>, String>>| {
            results
                .into_iter()
                .map(|r| {
                    r.map(|changes| {
                        changes
                            .into_iter()
                            .map(|change| PyOut {
                                change,
                                route: None,
                                key: None,
                            })
                            .collect()
                    })
                    .map_err(&conversion)
                })
                .collect()
        };
        if frame.rows.is_empty() {
            return Ok(finish(
                frame
                    .inputs
                    .iter()
                    .map(|r| r.as_ref().map(|_| Vec::new()).map_err(Clone::clone))
                    .collect(),
            ));
        }
        Interpreter::attach(|py| {
            let raised = |e: PyErr| {
                let (summary, traceback) = exception(py, &e);
                PyCallError {
                    kind: PyCallErrorKind::Exception,
                    message: format!("{}: {summary}", self.name),
                    traceback,
                }
            };
            let whole = |message: String| -> Vec<Result<Vec<Change>, String>> {
                frame
                    .inputs
                    .iter()
                    .map(|r| match r {
                        Ok(_) => Err(message.clone()),
                        Err(e) => Err(e.clone()),
                    })
                    .collect()
            };
            let input = match lazy_frame(py, frame.batch.clone()) {
                Ok(input) => input,
                Err(e) => return Ok(finish(whole(format!("cannot build the frame: {e}")))),
            };
            let result = self.function.bind(py).call1((input,)).map_err(raised)?;
            let collected = match is_lazy_frame(py, &result) {
                Ok(true) => result.call_method0("collect").map_err(raised)?,
                _ => {
                    return Ok(finish(whole(format!(
                        "returned {}, not a polars.LazyFrame",
                        type_name(&result)
                    ))));
                }
            };
            let (batches, out_schema, nulled) = match exported(py, &collected) {
                Ok(table) => table,
                Err(e) => return Ok(finish(whole(format!("cannot read the frame back: {e}")))),
            };
            let mut plan_for =
                |names: &[String]| self.plans.lock().expect("plans lock").get(schema, names);
            // A row that cannot be traced to its input is row data: the caller bisects it (R27).
            let results = arrow::from_frame(
                &out_schema,
                &batches,
                &nulled,
                &frame,
                changes,
                schema,
                &mut plan_for,
            )
            .map_err(&conversion)?;
            Ok(finish(results))
        })
    }

    /// The load-time dry run of a batch function (P5, P4a, R28): it is called on an empty frame
    /// with `schema`'s exact layout, and the plan it returns must resolve (`collect_schema()`,
    /// which fails on an unknown column with Polars' message) to a frame walle can read back:
    /// the meta columns kept (`_walle_row` first of all), every table column of its frame dtype,
    /// every new column of a dtype walle delivers, and every key column. Frame dtypes depend on
    /// the schema alone, so a frame this accepts is one every batch's frame matches. The error is
    /// the reason, for `pipelines[i].functions[j]`.
    pub fn dry_run(&self, schema: &Arc<TableSchema>) -> Result<(), String> {
        if self.kind != FunctionKind::Batch {
            return Err("not a batch function".to_owned());
        }
        Interpreter::attach(|py| {
            let raised = |e: PyErr| exception(py, &e).0;
            let input = lazy_frame(py, arrow::empty_frame(schema)).map_err(raised)?;
            let result = self.function.bind(py).call1((input,)).map_err(raised)?;
            if !is_lazy_frame(py, &result).map_err(raised)? {
                return Err(format!(
                    "returned {}, not a polars.LazyFrame",
                    type_name(&result)
                ));
            }
            let planned = result.call_method0("collect_schema").map_err(raised)?;
            let empty = DATA_FRAME
                .import(py, "polars", "DataFrame")
                .and_then(|df| {
                    let kwargs = PyDict::new(py);
                    kwargs.set_item("schema", &planned)?;
                    df.call((), Some(&kwargs))
                })
                .map_err(raised)?;
            let (_, out_schema, nulled) = exported(py, &empty).map_err(raised)?;
            arrow::check_layout(&out_schema, &nulled, schema)
        })
    }
}

/// `batch` as the function's argument: a `walle.Batch` of a `polars.LazyFrame`, handed over
/// through the Arrow PyCapsule stream (P15; no pyarrow).
fn lazy_frame<'py>(
    py: Interpreter<'py>,
    batch: arrow_array::RecordBatch,
) -> PyResult<Bound<'py, PyAny>> {
    let schema = batch.schema();
    let table = Bound::new(py, PyTable::try_new(vec![batch], schema)?)?;
    let frame = DATA_FRAME
        .import(py, "polars", "DataFrame")?
        .call1((table,))?
        .call_method0("lazy")?;
    BATCH.import(py, "walle.batch", "Batch")?.call1((frame,))
}

fn is_lazy_frame(py: Interpreter<'_>, value: &Bound<'_, PyAny>) -> PyResult<bool> {
    value.is_instance(LAZY_FRAME.import(py, "polars", "LazyFrame")?)
}

/// Exports a collected `polars.DataFrame` through its Arrow PyCapsule stream, with the Null
/// dtype (at any depth) cast to Boolean first: arrow-rs refuses Polars' Null arrays. Returns
/// the capsule and the names of the columns it cast.
const EXPORT_SOURCE: &std::ffi::CStr = cr#"
import polars as pl

def _no_null(dtype):
    if dtype == pl.Null:
        return pl.Boolean(), True
    if isinstance(dtype, pl.List):
        inner, changed = _no_null(dtype.inner)
        return pl.List(inner), changed
    if isinstance(dtype, pl.Struct):
        fields, changed = [], False
        for field in dtype.fields:
            inner, c = _no_null(field.dtype)
            fields.append(pl.Field(field.name, inner))
            changed = changed or c
        return pl.Struct(fields), changed
    return dtype, False

def export(frame):
    casts = {}
    for name, dtype in frame.schema.items():
        target, changed = _no_null(dtype)
        if changed:
            casts[name] = target
    if casts:
        frame = frame.with_columns(pl.col(n).cast(t) for n, t in casts.items())
    return frame.__arrow_c_stream__(), list(casts)
"#;

/// A collected `polars.DataFrame`'s batches and schema, and the columns cast off Null.
type Exported = (
    Vec<arrow_array::RecordBatch>,
    arrow_schema::SchemaRef,
    Vec<String>,
);

fn exported(py: Interpreter<'_>, frame: &Bound<'_, PyAny>) -> PyResult<Exported> {
    let export = EXPORT.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        let scope = PyDict::new(py);
        py.run(EXPORT_SOURCE, Some(&scope), Some(&scope))?;
        Ok(scope.get_item("export")?.expect("defined above").unbind())
    })?;
    let (capsule, nulled): (Bound<'_, PyAny>, Vec<String>) =
        export.bind(py).call1((frame,))?.extract()?;
    let table = PyTable::from_arrow_pycapsule(capsule.cast::<PyCapsule>()?)?;
    let (batches, schema) = table.into_inner();
    Ok((batches, schema, nulled))
}

/// `name` with its indefinite article: "an Insert", "a Delete".
fn article(name: &str) -> String {
    match name.starts_with(['A', 'E', 'I', 'O', 'U']) {
        true => format!("an {name}"),
        false => format!("a {name}"),
    }
}

/// An output's `route`: each field one of the sink's `fields`, of its kind (R18): a text field
/// takes a str, a map field (the headers) a dict of str to str.
fn route(route: &Bound<'_, PyAny>, fields: &[RouteField]) -> Result<Option<Route>, String> {
    if route.is_none() {
        return Ok(None);
    }
    let dict = route
        .cast::<PyDict>()
        .map_err(|_| format!("route must be a dict, got {}", type_name(route)))?;
    let mut out = Route::default();
    for (field, value) in dict.iter() {
        if !field.is_instance_of::<PyString>() {
            return Err(format!(
                "route has a field name of type {}, not str",
                type_name(&field)
            ));
        }
        let field: String = field.extract().map_err(py_err)?;
        let kind = fields
            .iter()
            .find(|f| f.name == field)
            .map(|f| f.kind)
            .ok_or_else(|| format!("route field {field} is not a route field of this sink"))?;
        let value = match kind {
            RouteKind::Text => match value.is_instance_of::<PyString>() {
                true => RouteValue::Text(value.extract().map_err(py_err)?),
                false => {
                    return Err(format!(
                        "route field {field} must be str, got {}",
                        type_name(&value)
                    ));
                }
            },
            RouteKind::Map => {
                let bad = |got: &Bound<'_, PyAny>| {
                    format!(
                        "route field {field} must be dict[str, str], got {}",
                        type_name(got)
                    )
                };
                let map = value.cast::<PyDict>().map_err(|_| bad(&value))?;
                let mut entries = std::collections::BTreeMap::new();
                for (k, v) in map.iter() {
                    for part in [&k, &v] {
                        if !part.is_instance_of::<PyString>() {
                            return Err(bad(part));
                        }
                    }
                    entries.insert(k.extract().map_err(py_err)?, v.extract().map_err(py_err)?);
                }
                RouteValue::Map(entries)
            }
        };
        out.0.insert(field, value);
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use walle_core::Position;
    use walle_core::SourceId;
    use walle_core::schema::Column;

    use super::*;

    fn schema(version: u32) -> Arc<TableSchema> {
        Arc::new(TableSchema {
            source_id: SourceId::from("pg"),
            namespace: "public".into(),
            table: "t".into(),
            version,
            columns: vec![Column {
                name: "id".into(),
                type_name: "int8".into(),
                nullable: false,
                key_ordinal: Some(1),
                source: serde_json::json!({}),
            }],
            first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
            last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        })
    }

    fn names(extra: &str) -> Vec<String> {
        vec!["id".to_owned(), extra.to_owned()]
    }

    #[test]
    fn plans_of_a_superseded_version_are_evicted() {
        let mut plans = Plans::default();
        let (v1, v2) = (schema(1), schema(2));
        plans.get(&v1, &names("a")).unwrap();
        plans.get(&v1, &names("b")).unwrap();
        assert_eq!(plans.len(), 2);
        plans.get(&v2, &names("a")).unwrap();
        assert_eq!(plans.len(), 1, "version 1's plans are gone");
        // An older version seen again is planned, but does not evict the newer one.
        plans.get(&v1, &names("a")).unwrap();
        assert_eq!(plans.len(), 2);
    }

    #[test]
    fn plans_start_over_at_the_cap() {
        let mut plans = Plans::default();
        let s = schema(1);
        for i in 0..MAX_PLANS {
            plans.get(&s, &names(&format!("c{i}"))).unwrap();
        }
        assert_eq!(plans.len(), MAX_PLANS);
        plans.get(&s, &names("one_more")).unwrap();
        assert_eq!(plans.len(), 1);
    }
}
