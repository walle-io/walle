//! The embedded ty type checker and the annotation pass (P5, R6, R7).
//!
//! The ty crates (`ty_python_semantic`, `ruff_db`, ...) are internal and unstable, so every use of
//! them is in this file, pinned exactly in `Cargo.toml`: a ty upgrade touches only this module.
//!
//! [`Checker`] mirrors how ty builds a project database (ty's own `ProjectDatabase` is not
//! published, so this is the same salsa database its `ty_python_semantic` tests use): the user's
//! file and the generated types module of its source (`walle_types.<source>`, R30) live in memory
//! under a first-party root, over the real site-packages read from disk. [`annotations`] is a syntactic pass over the function's
//! signature, against that module's `__walle_tables__`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use ruff_db::Db as SourceDb;
use ruff_db::diagnostic::{Diagnostic as TyDiagnostic, Severity as TySeverity};
use ruff_db::files::{File, Files, system_path_to_file};
use ruff_db::system::walk_directory::WalkDirectoryBuilder;
use ruff_db::system::{
    DirectoryEntry, InMemorySystem, MemoryFileSystem, Metadata, OsSystem, System, SystemPath,
    SystemPathBuf, SystemVirtualPath, WhichResult, WritableSystem,
};
use ruff_db::vendored::VendoredFileSystem;
use ruff_notebook::{Notebook, NotebookError};
use ruff_python_ast::token::TokenKind;
use ruff_python_ast::{self as ast, Expr, Operator, PythonVersion, Stmt};
use ruff_source_file::LineIndex;
use ruff_text_size::{Ranged, TextRange, TextSize};
use ty_module_resolver::{FallibleStrategy, SearchPathSettings};
use ty_python_core::program::ProgramSettings;
use ty_python_core::{Program, ProgramFile};
use ty_python_semantic::dependency::DependencyMetadata;
use ty_python_semantic::lint::{LintRegistry, RuleSelection};
use ty_python_semantic::{
    AnalysisSettings, PythonVersionSource, PythonVersionWithSource, default_lint_registry,
};

/// The in-memory first-party root. It must not exist on disk: paths under it never reach the OS.
const ROOT: &str = "/__walle_check__";
/// The package of the generated per-source types modules (R30).
const TYPES_PACKAGE: &str = "walle_types";
/// File names that would shadow a module the function imports.
const RESERVED_FILES: [&str; 3] = ["walle.py", "polars.py", "walle_types.py"];
/// Checked by `Checker::new`: the SDK resolves and ty reports this one known error.
const CANARY_FILE: &str = "walle_canary.py";
const CANARY: &str = "import walle\n\nx: walle.Out = 1\n";
const CANARY_STUBS: &str = "__walle_tables__: dict[str, tuple[str, bool]] = {}\n";
const CANARY_MODULE: &str = "walle_types.walle_canary";

/// ty's verdict on one point of the user's source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    /// 1-based.
    pub line: usize,
    /// 1-based, in characters.
    pub column: usize,
    pub severity: Severity,
    /// ty's rule name (`invalid-typed-dict-key`, `import-not-found`, `invalid-syntax`, ...), or
    /// walle's: `walle` (an unusable file name), `walle-stubs` (a diagnostic in the generated
    /// `walle_types` module) and `internal-error`.
    pub code: String,
    pub message: String,
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}: {}[{}] {}",
            self.line, self.column, self.severity, self.code, self.message
        )
    }
}

/// Ordered: a load fails on `>= Warning` (P5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Severity {
    Info,
    Warning,
    Error,
}

impl fmt::Display for Severity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Severity::Info => "info",
            Severity::Warning => "warning",
            Severity::Error => "error",
        })
    }
}

/// The checker cannot be built: a search path is missing or unusable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckSetupError(String);

impl fmt::Display for CheckSetupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "type checker setup: {}", self.0)
    }
}

impl std::error::Error for CheckSetupError {}

/// ty, embedded. One database is reused across checks (typeshed and site-packages are parsed
/// once); checks are serialized.
pub struct Checker {
    site_packages: Vec<SystemPathBuf>,
    state: Mutex<State>,
}

struct State {
    /// `None` after a panic whose rebuild failed: checks fail until a rebuild succeeds.
    db: Option<CheckDb>,
    /// The user file of the last check, removed before the next one.
    user_file: Option<SystemPathBuf>,
    /// The types module of the last check, removed before the next one when it differs, so only
    /// the checked source's types resolve.
    stubs_file: Option<SystemPathBuf>,
}

impl fmt::Debug for Checker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Checker")
            .field("site_packages", &self.site_packages)
            .finish_non_exhaustive()
    }
}

impl Checker {
    /// A checker with `site_packages` (read-only, in order) after the in-memory first-party
    /// root. Each must be an existing directory.
    pub fn new(site_packages: &[PathBuf]) -> Result<Checker, CheckSetupError> {
        let site_packages = site_packages
            .iter()
            .map(|p| {
                let p = std::path::absolute(p)
                    .map_err(|e| CheckSetupError(format!("{}: {e}", p.display())))?;
                SystemPathBuf::from_path_buf(p)
                    .map_err(|p| CheckSetupError(format!("{}: not UTF-8", p.display())))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let db = CheckDb::new(&site_packages)?;
        let checker = Checker {
            site_packages,
            state: Mutex::new(State {
                db: Some(db),
                user_file: None,
                stubs_file: None,
            }),
        };
        // Fail closed: a search path without the SDK (or a ty that reports nothing) would let
        // every function pass with `Unknown` types.
        let diagnostics = checker.check(CANARY, CANARY_FILE, CANARY_STUBS, CANARY_MODULE);
        match diagnostics.as_slice() {
            [d] if d.code == "invalid-assignment" && d.line == 3 => Ok(checker),
            _ => {
                let listed: Vec<String> = diagnostics.iter().map(ToString::to_string).collect();
                Err(CheckSetupError(format!(
                    "the canary check (`import walle` and one type error) must give exactly that \
                     error; is the walle SDK on the search path? Got: [{}]",
                    listed.join("; ")
                )))
            }
        }
    }

    /// ty's diagnostics for `user_source`, checked as `user_path`'s file name next to `stubs` as
    /// the module `module` (`walle_types.<source>`, [`crate::stubs::module_name`], R30); no other
    /// source's types module resolves. Syntax errors are diagnostics too; this never panics.
    pub fn check(
        &self,
        user_source: &str,
        user_path: &str,
        stubs: &str,
        module: &str,
    ) -> Vec<Diagnostic> {
        let Some(submodule) = types_submodule(module) else {
            return vec![internal(format!(
                "`{module}` is not a walle types module (`walle_types.<source>`)"
            ))];
        };
        let name = std::path::Path::new(user_path)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("function.py");
        if RESERVED_FILES.contains(&name) || !name.ends_with(".py") {
            return vec![Diagnostic {
                line: 1,
                column: 1,
                severity: Severity::Error,
                code: "walle".to_owned(),
                message: format!(
                    "{user_path}: a function file is a `.py` file not named {}",
                    RESERVED_FILES.join(", ")
                ),
            }];
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.db.is_none() {
            match CheckDb::new(&self.site_packages) {
                Ok(db) => state.db = Some(db),
                Err(e) => {
                    return vec![internal(format!(
                        "the type checker is unavailable after an earlier failure: {e}"
                    ))];
                }
            }
        }
        let result = catch_unwind(AssertUnwindSafe(|| {
            check_in(&mut state, user_source, name, stubs, submodule)
        }));
        match result {
            Ok(Ok(diagnostics)) => diagnostics,
            Ok(Err(message)) => vec![internal(message)],
            Err(panic) => {
                // The database may be mid-update: never reuse it. Without a fresh one, later
                // checks fail until a rebuild succeeds.
                *state = State {
                    db: CheckDb::new(&self.site_packages).ok(),
                    user_file: None,
                    stubs_file: None,
                };
                let message = panic
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_owned())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "unknown panic".to_owned());
                vec![internal(format!("the type checker panicked: {message}"))]
            }
        }
    }
}

/// `<source>` of the types module `walle_types.<source>`, when it is one.
fn types_submodule(module: &str) -> Option<&str> {
    let sub = module.strip_prefix(TYPES_PACKAGE)?.strip_prefix('.')?;
    let mut chars = sub.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        .then_some(())?;
    chars
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
        .then_some(sub)
}

fn internal(message: String) -> Diagnostic {
    Diagnostic {
        line: 1,
        column: 1,
        severity: Severity::Error,
        code: "internal-error".to_owned(),
        message,
    }
}

fn check_in(
    state: &mut State,
    user_source: &str,
    name: &str,
    stubs: &str,
    submodule: &str,
) -> Result<Vec<Diagnostic>, String> {
    let db = state.db.as_mut().ok_or("the type checker is unavailable")?;
    let root = SystemPath::new(ROOT);
    let user = root.join(name);
    let package = root.join(TYPES_PACKAGE);
    let init = package.join("__init__.py");
    let stubs_path = package.join(format!("{submodule}.py"));
    let stubs_name = format!("{TYPES_PACKAGE}/{submodule}.py");
    for (previous, current) in [
        (state.user_file.take(), &user),
        (state.stubs_file.take(), &stubs_path),
    ] {
        if let Some(previous) = previous
            && previous != *current
        {
            let _ = db.memory().remove_file(&previous);
            File::sync_path(db, &previous);
        }
    }
    // ty must not honour a suppression comment (R13): its keywords are blanked out first.
    let checked = neutralize_suppressions(user_source);
    for (path, content) in [(&init, ""), (&stubs_path, stubs), (&user, &*checked)] {
        db.memory()
            .write_file_all(path, content)
            .map_err(|e| format!("{path}: {e}"))?;
        File::sync_path(db, path);
    }
    state.user_file = Some(user.clone());
    state.stubs_file = Some(stubs_path.clone());

    // The stubs first: any diagnostic there fails the check, since a module that does not match
    // the SDK would type the user's code `Unknown` and hide its errors.
    let file = system_path_to_file(db, &stubs_path).map_err(|e| format!("{stubs_path}: {e}"))?;
    let index = LineIndex::from_source_text(stubs);
    let mut out: Vec<Diagnostic> = ty_python_semantic::Db::check_file(db, file)
        .iter()
        .map(|d| {
            let d = convert(d, &index, stubs);
            Diagnostic {
                line: 1,
                column: 1,
                severity: Severity::Error,
                code: "walle-stubs".to_owned(),
                message: format!(
                    "the generated walle_types module does not match the walle SDK: \
                     {stubs_name}:{}:{}: {}[{}] {}",
                    d.line, d.column, d.severity, d.code, d.message
                ),
            }
        })
        .collect();

    let file = system_path_to_file(db, &user).map_err(|e| format!("{user}: {e}"))?;
    let index = LineIndex::from_source_text(user_source);
    out.extend(
        ty_python_semantic::Db::check_file(db, file)
            .iter()
            .map(|d| convert(d, &index, user_source)),
    );
    Ok(out)
}

fn convert(d: &TyDiagnostic, index: &LineIndex, source: &str) -> Diagnostic {
    let (line, column) = d.range().map_or((1, 1), |range| {
        let at = index.line_column(range.start(), source);
        (at.line.get(), at.column.get())
    });
    Diagnostic {
        line,
        column,
        severity: match d.severity() {
            TySeverity::Hint | TySeverity::Info => Severity::Info,
            TySeverity::Warning => Severity::Warning,
            TySeverity::Error | TySeverity::Fatal => Severity::Error,
        },
        code: d.id().as_str().to_owned(),
        message: d.concise_message().to_string(),
    }
}

/// The salsa database: ty's default rules, Python 3.15, the in-memory root then site-packages.
#[salsa::db]
#[derive(Clone)]
struct CheckDb {
    storage: salsa::Storage<Self>,
    files: Files,
    system: OverlaySystem,
    vendored: VendoredFileSystem,
    settings: ProgramSettings,
    rules: Arc<RuleSelection>,
    analysis: Arc<AnalysisSettings>,
}

impl CheckDb {
    fn new(site_packages: &[SystemPathBuf]) -> Result<CheckDb, CheckSetupError> {
        let root = SystemPathBuf::from(ROOT);
        let memory = MemoryFileSystem::with_current_directory(&root);
        memory
            .create_directory_all(&root)
            .map_err(|e| CheckSetupError(e.to_string()))?;
        let system = OverlaySystem {
            root: root.clone(),
            memory: InMemorySystem::from_memory_fs(memory),
            os: OsSystem::new(SystemPath::new("/")),
        };
        let vendored = ty_vendored::file_system().clone();
        for path in site_packages {
            if !system.is_directory(path) {
                return Err(CheckSetupError(format!("{path}: not a directory")));
            }
        }
        let search_paths = SearchPathSettings {
            src_roots: vec![root],
            site_packages_paths: site_packages.to_vec(),
            ..SearchPathSettings::empty()
        }
        .to_search_paths(&system, &vendored, &FallibleStrategy)
        .map_err(|e| CheckSetupError(e.to_string()))?;
        let db = CheckDb {
            storage: salsa::Storage::new(None),
            files: Files::default(),
            system,
            vendored,
            settings: ProgramSettings {
                python_version: PythonVersionWithSource {
                    version: PythonVersion::PY315,
                    source: PythonVersionSource::default(),
                },
                python_platform: Default::default(),
                search_paths,
                python_environment: Ok(None),
            },
            rules: Arc::new(RuleSelection::from_registry(default_lint_registry())),
            // ty never honours `# type: ignore` (R13); `# ty: ignore` has no such setting, so
            // `neutralize_suppressions` blanks those out of the source.
            analysis: Arc::new(AnalysisSettings {
                respect_type_ignore_comments: false,
                ..AnalysisSettings::default()
            }),
        };
        db.settings.search_paths.try_register_static_roots(&db);
        Ok(db)
    }

    fn memory(&self) -> &MemoryFileSystem {
        self.system.memory.fs()
    }

    fn program(&self) -> Program<'_> {
        Program::from_settings(self, &self.settings)
    }
}

#[salsa::db]
impl salsa::Database for CheckDb {}

#[salsa::db]
impl SourceDb for CheckDb {
    fn vendored(&self) -> &VendoredFileSystem {
        &self.vendored
    }

    fn system(&self) -> &dyn System {
        &self.system
    }

    fn files(&self) -> &Files {
        &self.files
    }
}

#[salsa::db]
impl ty_module_resolver::Db for CheckDb {}

#[salsa::db]
impl ty_python_core::Db for CheckDb {
    fn should_check_file(&self, file: File) -> bool {
        !file.path(self).is_vendored_path()
    }
}

#[salsa::db]
impl ty_python_semantic::Db for CheckDb {
    fn check_file(&self, file: File) -> Vec<TyDiagnostic> {
        ty_python_semantic::check_file_unwrap(self, self.program_file(file))
    }

    fn program_file(&self, file: File) -> ProgramFile<'_> {
        self.program().program_file(self, file)
    }

    fn project_root(&self, _file: File) -> &SystemPath {
        SystemPath::new(ROOT)
    }

    fn python_version_with_source(&self, _file: File) -> &PythonVersionWithSource {
        &self.settings.python_version
    }

    fn rule_selection(&self, _file: File) -> &RuleSelection {
        &self.rules
    }

    fn lint_registry(&self) -> &LintRegistry {
        default_lint_registry()
    }

    fn analysis_settings(&self, _file: File) -> &AnalysisSettings {
        &self.analysis
    }

    fn dependency_metadata(&self, _file: File) -> Option<&DependencyMetadata> {
        None
    }

    fn verbose(&self) -> bool {
        false
    }

    fn is_open_file(&self, _file: File) -> bool {
        false
    }

    fn dyn_clone(&self) -> Box<dyn ty_python_semantic::Db> {
        Box::new(self.clone())
    }
}

/// Paths under `root` live in memory; every other path is the real file system, read-only (no
/// writable view, no environment, no commands).
#[derive(Debug, Clone)]
struct OverlaySystem {
    root: SystemPathBuf,
    memory: InMemorySystem,
    os: OsSystem,
}

impl OverlaySystem {
    fn pick(&self, path: &SystemPath) -> &dyn System {
        if path.starts_with(&self.root) {
            &self.memory
        } else {
            &self.os
        }
    }
}

impl System for OverlaySystem {
    fn path_metadata(&self, path: &SystemPath) -> std::io::Result<Metadata> {
        self.pick(path).path_metadata(path)
    }

    fn canonicalize_path(&self, path: &SystemPath) -> std::io::Result<SystemPathBuf> {
        self.pick(path).canonicalize_path(path)
    }

    fn is_same_file(&self, first: &SystemPath, second: &SystemPath) -> std::io::Result<bool> {
        if first.starts_with(&self.root) != second.starts_with(&self.root) {
            return Ok(false);
        }
        self.pick(first).is_same_file(first, second)
    }

    fn which(&self, binary_name: &str) -> WhichResult {
        self.memory.which(binary_name)
    }

    fn read_to_string(&self, path: &SystemPath) -> std::io::Result<String> {
        self.pick(path).read_to_string(path)
    }

    fn read_to_notebook(&self, path: &SystemPath) -> Result<Notebook, NotebookError> {
        self.pick(path).read_to_notebook(path)
    }

    fn read_virtual_path_to_string(&self, path: &SystemVirtualPath) -> std::io::Result<String> {
        self.memory.read_virtual_path_to_string(path)
    }

    fn read_virtual_path_to_notebook(
        &self,
        path: &SystemVirtualPath,
    ) -> Result<Notebook, NotebookError> {
        self.memory.read_virtual_path_to_notebook(path)
    }

    fn current_directory(&self) -> &SystemPath {
        &self.root
    }

    fn user_config_directory(&self) -> Option<SystemPathBuf> {
        None
    }

    fn cache_dir(&self) -> Option<SystemPathBuf> {
        None
    }

    fn read_directory<'a>(
        &'a self,
        path: &SystemPath,
    ) -> std::io::Result<Box<dyn Iterator<Item = std::io::Result<DirectoryEntry>> + 'a>> {
        self.pick(path).read_directory(path)
    }

    fn walk_directory(&self, path: &SystemPath) -> WalkDirectoryBuilder {
        self.pick(path).walk_directory(path)
    }

    fn as_writable(&self) -> Option<&dyn WritableSystem> {
        None
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn dyn_clone(&self) -> Box<dyn System> {
        Box::new(self.clone())
    }
}

// The annotation pass.

/// The row ops a per-change function declares for one table (R6).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpSet {
    pub insert: bool,
    pub update: bool,
    pub delete: bool,
    pub read: bool,
}

impl OpSet {
    fn union(&mut self, other: OpSet) {
        self.insert |= other.insert;
        self.update |= other.update;
        self.delete |= other.delete;
        self.read |= other.read;
    }
}

/// What a function is, from its signature. Tables are `<namespace>.<table>`, sorted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FunctionKind {
    /// `@walle.transform`: one change in, `list[walle.Out]` out.
    Change { tables: Vec<(String, OpSet)> },
    /// `@walle.batch_transform`: a `walle.Batch[T]` in, a `polars.LazyFrame` out.
    Batch { tables: Vec<String> },
}

/// The kind and tables of the top-level function `function` in `user_source`, from its
/// decorator and annotations (P5, R6, R7), against `stubs`, the types module `module`
/// (`walle_types.<source>` of the function's pipeline's source, R30) the source is checked with.
/// The types come from that module only: importing another source's types module (or the bare
/// `walle_types` package) is an error naming both. Every type argument must be the table's
/// generated type: an `Update`'s after
/// image `<Name>Update` (R9), the key `<Name>Key`, the before image `<Name>` under `REPLICA
/// IDENTITY FULL` and `<Name>Key` otherwise. The error says what is wrong and what is expected.
///
/// Only top-level imports and `type` aliases count: imports inside `if TYPE_CHECKING:` (or any
/// other block) are ignored, so a name imported only there does not resolve.
pub fn annotations(
    user_source: &str,
    function: &str,
    stubs: &str,
    module: &str,
) -> Result<FunctionKind, String> {
    let tables = StubTables::parse(stubs)?;
    let parsed = ruff_python_parser::parse_module(user_source)
        .map_err(|e| format!("syntax error: {}", e.error))?;
    suppressions(&parsed, user_source)?;
    no_type_check(parsed.suite(), user_source)?;
    own_types_only(parsed.suite(), module, &tables)?;
    let module = Module::new(parsed.suite(), &tables, module);
    let def = parsed
        .suite()
        .iter()
        .rev()
        .find_map(|s| match s {
            Stmt::FunctionDef(def) if def.name.as_str() == function => Some(def),
            _ => None,
        })
        .ok_or_else(|| format!("no function `{function}` at the top level of the module"))?;
    if def.is_async {
        return Err(format!(
            "`{function}` is async: a walle function is a plain `def`"
        ));
    }

    let decorators: Vec<String> = def
        .decorator_list
        .iter()
        .filter_map(|d| match module.resolve(&d.expression) {
            Some(Resolved::Sdk(name)) if name == "transform" || name == "batch_transform" => {
                Some(name)
            }
            _ => None,
        })
        .collect();
    let decorators: Vec<&str> = decorators.iter().map(String::as_str).collect();
    let batch = match decorators.as_slice() {
        ["transform"] => false,
        ["batch_transform"] => true,
        _ => {
            return Err(format!(
                "`{function}` must be decorated with exactly one of @walle.transform and \
                 @walle.batch_transform"
            ));
        }
    };

    let p = &def.parameters;
    let params: Vec<&ast::Parameter> = p
        .posonlyargs
        .iter()
        .chain(&p.args)
        .map(|a| &a.parameter)
        .collect();
    let others =
        p.kwonlyargs.len() + usize::from(p.vararg.is_some()) + usize::from(p.kwarg.is_some());
    let [param] = params.as_slice() else {
        return Err(format!("`{function}` must take exactly one parameter"));
    };
    if others != 0 {
        return Err(format!("`{function}` must take exactly one parameter"));
    }
    let annotation = param.annotation.as_deref().ok_or_else(|| {
        format!(
            "parameter `{}` of `{function}` needs a type annotation",
            param.name
        )
    })?;
    let returns = def
        .returns
        .as_deref()
        .ok_or_else(|| format!("`{function}` needs a return annotation"))?;

    // The parameter first: a wrong decorator shows as a parameter of the other kind.
    let mut changes = BTreeMap::new();
    let as_change = module.change(annotation, user_source, 0, &mut changes);
    let mut batches = BTreeSet::new();
    let as_batch = module.batch(annotation, user_source, &mut batches);
    let wrong = |is, should| {
        format!("`{function}` takes a {is}: decorate it with @walle.{should}, not the other one")
    };
    if batch {
        match (as_batch, as_change) {
            (Ok(()), _) => {}
            (Err(_), Ok(())) => return Err(wrong("change", "transform")),
            (Err(e), Err(_)) => return Err(e),
        }
        if !module.is_lazy_frame(returns, user_source) {
            return Err(format!(
                "@walle.batch_transform `{function}` must return `polars.LazyFrame`, not `{}`",
                text(returns, user_source)
            ));
        }
        Ok(FunctionKind::Batch {
            tables: batches.into_iter().collect(),
        })
    } else {
        match (as_change, as_batch) {
            (Ok(()), _) => {}
            (Err(_), Ok(())) => return Err(wrong("batch", "batch_transform")),
            (Err(e), Err(_)) => return Err(e),
        }
        if !module.is_out_list(returns, user_source) {
            return Err(format!(
                "@walle.transform `{function}` must return `list[walle.Out]`, not `{}`",
                text(returns, user_source)
            ));
        }
        Ok(FunctionKind::Change {
            tables: changes.into_iter().collect(),
        })
    }
}

/// R13: a `# type: ignore` or `# ty: ignore` comment anywhere in the file is an error, since it
/// would hide what the load-time check is there to catch. (The checker never honours them either:
/// see [`neutralize_suppressions`].)
fn suppressions(
    parsed: &ruff_python_parser::Parsed<ast::ModModule>,
    source: &str,
) -> Result<(), String> {
    let Some((comment, _)) = suppression_keywords(parsed.tokens(), source)
        .into_iter()
        .next()
    else {
        return Ok(());
    };
    let at = LineIndex::from_source_text(source).line_column(comment.start(), source);
    Err(format!(
        "line {}, column {}: suppression comments are not allowed in walle functions (`{}`)",
        at.line.get(),
        at.column.get(),
        source[comment.start().to_usize()..comment.end().to_usize()].trim()
    ))
}

/// Whether the top-level function `function` of `source` may set an output's Kafka record key:
/// a call of the SDK's `Out` or `Out.of` (by that name, bare or as an attribute such as
/// `walle.Out.of`, or by a top-level `from walle import Out as <alias>`) with a `key=` keyword, anywhere in the function's body (nested definitions
/// included). Other calls with `key=` (`sorted`, `max`, `dict`), assignments to a `key` name,
/// comments, strings and other functions of the file do not count. It is the T3 re-keying WARN
/// at load (P14); a syntax error, or no such function, is an error.
pub fn sets_record_key(source: &str, function: &str) -> Result<bool, String> {
    use ruff_python_ast::visitor::{self, Visitor};

    /// `Out` (or one of `names`), `<x>.Out`, and the same with `.of`.
    fn is_out(callee: &Expr, names: &[&str]) -> bool {
        let names_out = |e: &Expr| match e {
            Expr::Name(n) => names.contains(&n.id.as_str()),
            Expr::Attribute(a) => a.attr.as_str() == "Out",
            _ => false,
        };
        match callee {
            Expr::Attribute(a) if a.attr.as_str() == "of" => names_out(&a.value),
            e => names_out(e),
        }
    }

    struct Find<'n>(bool, &'n [&'n str]);

    impl<'a> Visitor<'a> for Find<'_> {
        fn visit_expr(&mut self, expr: &'a Expr) {
            if let Expr::Call(call) = expr
                && is_out(&call.func, self.1)
                && call
                    .arguments
                    .keywords
                    .iter()
                    .any(|k| k.arg.as_ref().is_some_and(|a| a.as_str() == "key"))
            {
                self.0 = true;
            }
            if !self.0 {
                visitor::walk_expr(self, expr);
            }
        }
    }

    let parsed = ruff_python_parser::parse_module(source)
        .map_err(|e| format!("syntax error: {}", e.error))?;
    let def = parsed
        .suite()
        .iter()
        .rev()
        .find_map(|s| match s {
            Stmt::FunctionDef(def) if def.name.as_str() == function => Some(def),
            _ => None,
        })
        .ok_or_else(|| format!("no function `{function}` at the top level of the module"))?;
    // `Out` and the local names `from walle[.<module>] import Out as <alias>` binds.
    let mut names = vec!["Out"];
    for stmt in parsed.suite() {
        if let Stmt::ImportFrom(import) = stmt
            && import
                .module
                .as_ref()
                .is_some_and(|m| m.as_str() == "walle" || m.as_str().starts_with("walle."))
        {
            names.extend(
                import
                    .names
                    .iter()
                    .filter(|a| a.name.as_str() == "Out")
                    .filter_map(|a| a.asname.as_ref().map(|n| n.as_str())),
            );
        }
    }
    let mut find = Find(false, &names);
    find.visit_body(&def.body);
    Ok(find.0)
}

/// `typing(_extensions).no_type_check` (and `no_type_check_decorator`) anywhere in the file is an
/// error: ty silences every diagnostic of a function it decorates, like a suppression comment
/// (R13). Any import, name or attribute of those names counts, so aliases are caught at their
/// import.
fn no_type_check(suite: &[Stmt], source: &str) -> Result<(), String> {
    use ruff_python_ast::visitor::{self, Visitor};

    const NAMES: [&str; 2] = ["no_type_check", "no_type_check_decorator"];

    #[derive(Default)]
    struct Find(Option<ruff_text_size::TextSize>);

    impl<'a> Visitor<'a> for Find {
        fn visit_stmt(&mut self, stmt: &'a Stmt) {
            if self.0.is_none() {
                visitor::walk_stmt(self, stmt);
            }
        }

        fn visit_expr(&mut self, expr: &'a Expr) {
            let hit = match expr {
                Expr::Name(n) => NAMES.contains(&n.id.as_str()),
                Expr::Attribute(a) => NAMES.contains(&a.attr.as_str()),
                _ => false,
            };
            if hit {
                self.0.get_or_insert(match expr {
                    Expr::Attribute(a) => a.attr.start(),
                    e => e.start(),
                });
            } else {
                visitor::walk_expr(self, expr);
            }
        }

        fn visit_alias(&mut self, alias: &'a ast::Alias) {
            if NAMES.contains(&alias.name.as_str().rsplit('.').next().unwrap_or("")) {
                self.0.get_or_insert(alias.name.start());
            }
        }
    }

    let mut find = Find::default();
    find.visit_body(suite);
    match find.0 {
        None => Ok(()),
        Some(at) => {
            let at = LineIndex::from_source_text(source).line_column(at, source);
            Err(format!(
                "line {}, column {}: no_type_check is not allowed in walle functions",
                at.line.get(),
                at.column.get()
            ))
        }
    }
}

/// The suppression comments ty would read, each as (its comment token, its `type`/`ty` keyword).
///
/// This mirrors ty 0.0.24's `SuppressionParser` (not public): every `#` in a comment token
/// starts a candidate; after optional whitespace comes `type` or `ty`, optional whitespace, `:`,
/// optional whitespace and `ignore`. ty then wants whitespace, `[codes]` or the end, and reports
/// anything else as an invalid suppression; those are included too (fail closed).
fn suppression_keywords(tokens: &[ast::token::Token], source: &str) -> Vec<(TextRange, TextRange)> {
    let mut found = Vec::new();
    for token in tokens {
        if token.kind() != TokenKind::Comment {
            continue;
        }
        let range = token.range();
        let start = range.start().to_usize();
        let comment = &source[start..range.end().to_usize()];
        for (hash, _) in comment.match_indices('#') {
            let after_hash = &comment[hash + 1..];
            let rest = after_hash.trim_start();
            let keyword_at = start + hash + 1 + (after_hash.len() - rest.len());
            let keyword = if rest.starts_with("type") {
                "type"
            } else if rest.starts_with("ty") {
                "ty"
            } else {
                continue;
            };
            let is_suppression = rest[keyword.len()..]
                .trim_start()
                .strip_prefix(':')
                .is_some_and(|r| r.trim_start().starts_with("ignore"));
            if is_suppression {
                let keyword = TextRange::at(
                    TextSize::try_from(keyword_at).expect("a source under 4 GiB"),
                    TextSize::of(keyword),
                );
                found.push((range, keyword));
            }
        }
    }
    found
}

/// `source` with the keyword of every suppression comment overwritten by `x`s (same length, so
/// every position stays), so ty reads no `# ty: ignore`. (`type: ignore` is also off in the
/// analysis settings; ty 0.0.24 has no setting for `ty: ignore`.)
fn neutralize_suppressions(source: &str) -> std::borrow::Cow<'_, str> {
    let parsed =
        ruff_python_parser::parse_unchecked_source(source, ruff_python_ast::PySourceType::Python);
    let keywords = suppression_keywords(parsed.tokens(), source);
    if keywords.is_empty() {
        return std::borrow::Cow::Borrowed(source);
    }
    let mut out = source.to_owned();
    for (_, keyword) in keywords {
        let range = keyword.start().to_usize()..keyword.end().to_usize();
        out.replace_range(range.clone(), &"x".repeat(range.len()));
    }
    std::borrow::Cow::Owned(out)
}

fn text<'s>(expr: &Expr, source: &'s str) -> &'s str {
    let range = expr.range();
    source
        .get(range.start().to_usize()..range.end().to_usize())
        .unwrap_or("?")
}

/// The tables of a `walle_types` module: `<Name>` to the table and whether its before image is
/// the full row.
struct StubTables {
    by_name: HashMap<String, (String, bool)>,
}

impl StubTables {
    fn parse(stubs: &str) -> Result<StubTables, String> {
        let bad = |what: &str| format!("the walle_types module is not walle's: {what}");
        let parsed = ruff_python_parser::parse_module(stubs).map_err(|e| bad(&e.to_string()))?;
        let map = parsed
            .suite()
            .iter()
            .find_map(|s| {
                let (target, value) = match s {
                    Stmt::AnnAssign(a) => (&*a.target, a.value.as_deref()?),
                    Stmt::Assign(a) if a.targets.len() == 1 => (&a.targets[0], &*a.value),
                    _ => return None,
                };
                match (target, value) {
                    (Expr::Name(n), Expr::Dict(d)) if n.id.as_str() == "__walle_tables__" => {
                        Some(d)
                    }
                    _ => None,
                }
            })
            .ok_or_else(|| bad("no `__walle_tables__`"))?;
        let mut by_name = HashMap::new();
        for item in &map.items {
            let entry = match (&item.key, &item.value) {
                (Some(Expr::StringLiteral(name)), Expr::Tuple(t)) => match t.elts.as_slice() {
                    [Expr::StringLiteral(table), Expr::BooleanLiteral(full)] => Some((
                        name.value.to_str().to_owned(),
                        (table.value.to_str().to_owned(), full.value),
                    )),
                    _ => None,
                },
                _ => None,
            };
            let Some((name, entry)) = entry else {
                return Err(bad(&format!(
                    "`__walle_tables__` entry `{}` is not `\"<Name>\": (\"<table>\", <full identity>)`",
                    item.key.as_ref().map_or("**", |k| text(k, stubs))
                )));
            };
            by_name.insert(name, entry);
        }
        Ok(StubTables { by_name })
    }

    /// The `<Name>` whose generated types include `name`, with that type's role. The generator
    /// never lets one table's `<Name>Key` (or `Update`, `Change`) be another's `<Name>`.
    fn role(&self, name: &str) -> Option<(&str, Role)> {
        [
            (Some(name), Role::Row),
            (name.strip_suffix("Key"), Role::Key),
            (name.strip_suffix("Update"), Role::Update),
            (name.strip_suffix("Change"), Role::Change),
        ]
        .into_iter()
        .find_map(|(base, role)| {
            let (base, _) = self.by_name.get_key_value(base?)?;
            Some((base.as_str(), role))
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Row,
    Key,
    Update,
    Change,
}

fn union_members<'e>(expr: &'e Expr, out: &mut Vec<&'e Expr>) {
    match expr {
        Expr::BinOp(b) if b.op == Operator::BitOr => {
            union_members(&b.left, out);
            union_members(&b.right, out);
        }
        e => out.push(e),
    }
}

/// Every import of a types module in `suite` (at any depth) is of `module`, the function's own
/// source's (R30): another source's types, or the bare `walle_types` package, are refused.
fn own_types_only(suite: &[Stmt], module: &str, tables: &StubTables) -> Result<(), String> {
    let mut imported: Vec<String> = Vec::new();
    collect_imports(suite, &mut imported);
    for path in imported {
        // `from walle_types import Orders`: a type, not a source's module.
        if let Some(name) = path.strip_prefix("walle_types.")
            && path != module
            && !name.contains('.')
            && (tables.role(name).is_some() || name.starts_with(|c: char| c.is_ascii_uppercase()))
        {
            return Err(format!(
                "imports `{name}` from `{TYPES_PACKAGE}` itself; import it from `{module}`"
            ));
        }
        let in_package = path == TYPES_PACKAGE || path.starts_with("walle_types.");
        let own = path == module || path.starts_with(&format!("{module}."));
        if in_package && !own {
            return Err(match path.as_str() {
                TYPES_PACKAGE => format!(
                    "imports from `{TYPES_PACKAGE}` itself; import its source's types from `{module}`"
                ),
                other => format!(
                    "imports `{other}`, another source's types; a function uses only its \
                     pipeline's source's types, `{module}`"
                ),
            });
        }
    }
    Ok(())
}

/// The modules `suite` imports (`import a.b`, `from a.b import c`), in nested blocks too.
fn collect_imports(suite: &[Stmt], out: &mut Vec<String>) {
    for stmt in suite {
        match stmt {
            Stmt::Import(i) => out.extend(i.names.iter().map(|a| a.name.to_string())),
            Stmt::ImportFrom(i) if i.level == 0 => {
                if let Some(from) = &i.module {
                    match from.as_str() {
                        // `from walle_types import shop` imports `walle_types.shop`; `*` (or
                        // a name that is not a module) is the package itself.
                        TYPES_PACKAGE => {
                            out.extend(i.names.iter().map(|a| match a.name.as_str() {
                                "*" => TYPES_PACKAGE.to_owned(),
                                name => format!("{TYPES_PACKAGE}.{name}"),
                            }))
                        }
                        from => out.push(from.to_owned()),
                    }
                }
            }
            Stmt::FunctionDef(d) => collect_imports(&d.body, out),
            Stmt::ClassDef(c) => collect_imports(&c.body, out),
            Stmt::If(i) => {
                collect_imports(&i.body, out);
                for clause in &i.elif_else_clauses {
                    collect_imports(&clause.body, out);
                }
            }
            Stmt::Try(t) => {
                collect_imports(&t.body, out);
                for handler in &t.handlers {
                    let ast::ExceptHandler::ExceptHandler(h) = handler;
                    collect_imports(&h.body, out);
                }
                collect_imports(&t.orelse, out);
                collect_imports(&t.finalbody, out);
            }
            Stmt::With(w) => collect_imports(&w.body, out),
            Stmt::For(f) => {
                collect_imports(&f.body, out);
                collect_imports(&f.orelse, out);
            }
            Stmt::While(w) => {
                collect_imports(&w.body, out);
                collect_imports(&w.orelse, out);
            }
            Stmt::Match(m) => {
                for case in &m.cases {
                    collect_imports(&case.body, out);
                }
            }
            _ => {}
        }
    }
}

/// What a name in the user's module stands for.
#[derive(Debug, Clone, PartialEq)]
enum Resolved<'a> {
    /// A name exported by the SDK (`walle` or a submodule): `Insert`, `Out`, `transform`, ...
    Sdk(String),
    /// A name in the function's own source's types module (`walle_types.<source>`).
    Types(String),
    /// A name in `polars` (or a submodule).
    Polars(String),
    /// `list` (the builtin, unless rebound).
    List,
    /// A PEP 695 alias of this module.
    Alias(&'a Expr),
}

/// The user's module: its top-level imports and `type` aliases.
struct Module<'a> {
    /// Local name to the dotted path it binds (`wt` -> `walle_types.shop`, `I` -> `walle.Insert`).
    imports: HashMap<&'a str, String>,
    aliases: HashMap<&'a str, &'a Expr>,
    /// The function's own source's types module, `walle_types.<source>`.
    types_module: &'a str,
    /// `from walle_types.<source> import *`.
    star_types: bool,
    /// `from walle import *`.
    star_sdk: bool,
    tables: &'a StubTables,
}

/// The SDK's names a signature uses, for `from walle import *`.
const SDK_NAMES: [&str; 8] = [
    "Insert",
    "Read",
    "Update",
    "Delete",
    "Out",
    "Batch",
    "transform",
    "batch_transform",
];

impl<'a> Module<'a> {
    fn new(suite: &'a [Stmt], tables: &'a StubTables, types_module: &'a str) -> Module<'a> {
        let mut module = Module {
            imports: HashMap::new(),
            aliases: HashMap::new(),
            types_module,
            star_types: false,
            star_sdk: false,
            tables,
        };
        for stmt in suite {
            match stmt {
                Stmt::Import(i) => {
                    for a in &i.names {
                        let path = a.name.as_str();
                        let (local, path) = match &a.asname {
                            Some(local) => (local.as_str(), path),
                            // `import walle.changes` binds `walle`.
                            None => {
                                let first = path.split('.').next().unwrap_or(path);
                                (first, first)
                            }
                        };
                        module.aliases.remove(local);
                        module.imports.insert(local, path.to_owned());
                    }
                }
                Stmt::ImportFrom(i) if i.level == 0 => {
                    let Some(from) = &i.module else { continue };
                    for a in &i.names {
                        if a.name.as_str() == "*" {
                            match from.as_str() {
                                f if f == types_module => module.star_types = true,
                                "walle" => module.star_sdk = true,
                                _ => {}
                            }
                            continue;
                        }
                        let local = a.asname.as_ref().unwrap_or(&a.name).as_str();
                        module.aliases.remove(local);
                        module
                            .imports
                            .insert(local, format!("{}.{}", from.as_str(), a.name.as_str()));
                    }
                }
                Stmt::TypeAlias(t) => {
                    if let Expr::Name(n) = &*t.name {
                        module.imports.remove(n.id.as_str());
                        module.aliases.insert(n.id.as_str(), &t.value);
                    }
                }
                _ => {}
            }
        }
        module
    }

    fn resolve(&self, expr: &Expr) -> Option<Resolved<'a>> {
        if let Expr::Name(n) = expr {
            let id = n.id.as_str();
            if let Some(alias) = self.aliases.get(id) {
                return Some(Resolved::Alias(alias));
            }
            if !self.imports.contains_key(id) {
                return if self.star_types && self.tables.role(id).is_some() {
                    Some(Resolved::Types(id.to_owned()))
                } else if self.star_sdk && SDK_NAMES.contains(&id) {
                    Some(Resolved::Sdk(id.to_owned()))
                } else if id == "list" {
                    Some(Resolved::List)
                } else {
                    None
                };
            }
        }
        let dotted = self.dotted(expr)?;
        let (module, name) = dotted.rsplit_once('.')?;
        let root = module.split('.').next().unwrap_or(module);
        match (root, module) {
            (_, m) if m == self.types_module => Some(Resolved::Types(name.to_owned())),
            ("walle", _) => Some(Resolved::Sdk(name.to_owned())),
            ("polars", _) => Some(Resolved::Polars(name.to_owned())),
            (_, "builtins") if name == "list" => Some(Resolved::List),
            _ => None,
        }
    }

    fn dotted(&self, expr: &Expr) -> Option<String> {
        match expr {
            Expr::Name(n) => self.imports.get(n.id.as_str()).cloned(),
            Expr::Attribute(a) => Some(format!("{}.{}", self.dotted(&a.value)?, a.attr.as_str())),
            _ => None,
        }
    }

    fn is_sdk(&self, expr: &Expr, name: &str) -> bool {
        matches!(self.resolve(expr), Some(Resolved::Sdk(n)) if n == name)
    }

    fn is_out_list(&self, expr: &Expr, source: &str) -> bool {
        with_unquoted(expr, source, |expr, _| match expr {
            Expr::Subscript(s) => {
                self.resolve(&s.value) == Some(Resolved::List) && self.is_sdk(&s.slice, "Out")
            }
            _ => false,
        })
        .unwrap_or(false)
    }

    fn is_lazy_frame(&self, expr: &Expr, source: &str) -> bool {
        with_unquoted(
            expr,
            source,
            |expr, _| matches!(self.resolve(expr), Some(Resolved::Polars(n)) if n == "LazyFrame"),
        )
        .unwrap_or(false)
    }

    /// A generated type argument: its table's `<Name>` and its role.
    fn types_arg(&self, expr: &Expr) -> Option<(&'a str, Role)> {
        match self.resolve(expr)? {
            Resolved::Types(name) => self.tables.role(&name),
            _ => None,
        }
    }

    fn change(
        &self,
        expr: &Expr,
        source: &str,
        depth: usize,
        out: &mut BTreeMap<String, OpSet>,
    ) -> Result<(), String> {
        if depth > 16 {
            return Err("the parameter's type aliases nest too deep".to_owned());
        }
        with_unquoted(expr, source, |expr, source| {
            let mut members = Vec::new();
            union_members(expr, &mut members);
            for m in members {
                self.change_member(m, source, depth, out)?;
            }
            Ok(())
        })?
    }

    fn change_member(
        &self,
        expr: &Expr,
        source: &str,
        depth: usize,
        out: &mut BTreeMap<String, OpSet>,
    ) -> Result<(), String> {
        let shape = || {
            format!(
                "the parameter's type must be a union of walle `Insert[A, K]`, `Update[A, K, B]`, \
                 `Delete[K, B]` and `Read[A, K]` of the walle_types names (or a `<Name>Change`), \
                 not `{}`",
                text(expr, source)
            )
        };
        // `change` already split the `|` union: any other operator is not a shape walle knows.
        if matches!(expr, Expr::StringLiteral(_)) {
            return self.change(expr, source, depth + 1, out);
        }
        if let Expr::Subscript(sub) = expr {
            let Some(Resolved::Sdk(class)) = self.resolve(&sub.value) else {
                return Err(shape());
            };
            let (form, roles, op): (&str, &[Role], OpSet) = match class.as_str() {
                "Insert" => (
                    "Insert[A, K]",
                    &[Role::Row, Role::Key],
                    OpSet {
                        insert: true,
                        ..OpSet::default()
                    },
                ),
                "Read" => (
                    "Read[A, K]",
                    &[Role::Row, Role::Key],
                    OpSet {
                        read: true,
                        ..OpSet::default()
                    },
                ),
                "Update" => (
                    "Update[A, K, B]",
                    &[Role::Update, Role::Key, Role::Row],
                    OpSet {
                        update: true,
                        ..OpSet::default()
                    },
                ),
                "Delete" => (
                    "Delete[K, B]",
                    &[Role::Key, Role::Row],
                    OpSet {
                        delete: true,
                        ..OpSet::default()
                    },
                ),
                _ => return Err(shape()),
            };
            let args: Vec<&Expr> = match &*sub.slice {
                Expr::Tuple(t) => t.elts.iter().collect(),
                e => vec![e],
            };
            if args.len() != roles.len() {
                return Err(format!(
                    "`{}` must be `{form}` ({} type arguments)",
                    text(expr, source),
                    roles.len()
                ));
            }
            // The table is the key's (`<Name>Key`), else the first generated name's.
            let key_at = roles.iter().position(|r| *r == Role::Key).unwrap_or(0);
            let base = self
                .types_arg(args[key_at])
                .filter(|(_, r)| *r == Role::Key)
                .or_else(|| args.iter().find_map(|a| self.types_arg(a)))
                .map(|(base, _)| base)
                .ok_or_else(|| {
                    format!(
                        "`{}`: K must be a table's `<Name>Key` from walle_types",
                        text(expr, source)
                    )
                })?;
            let (table, full) = &self.tables.by_name[base];
            for (arg, role) in args.iter().zip(roles) {
                let (want, what) = match role {
                    Role::Row if form.starts_with("Update") || form.starts_with("Delete") => (
                        if *full {
                            base.to_owned()
                        } else {
                            format!("{base}Key")
                        },
                        if *full {
                            "the before image (B; the table has REPLICA IDENTITY FULL)"
                        } else {
                            "the before image (B; the table's key, it is not REPLICA IDENTITY FULL)"
                        },
                    ),
                    Role::Row => (base.to_owned(), "the after image (A)"),
                    Role::Key => (format!("{base}Key"), "the key (K)"),
                    Role::Update => (
                        format!("{base}Update"),
                        "the after image (A; it types unchanged TOAST columns `Unchanged`)",
                    ),
                    Role::Change => unreachable!("never an argument role"),
                };
                let ok = match self.types_arg(arg) {
                    Some((b, r)) => b == base && type_name(b, r) == want,
                    None => false,
                };
                if !ok {
                    return Err(format!(
                        "`{}`: {what} of {table} must be `{want}` from walle_types, not `{}`",
                        text(expr, source),
                        text(arg, source)
                    ));
                }
            }
            out.entry(table.clone()).or_default().union(op);
            return Ok(());
        }
        match self.resolve(expr) {
            Some(Resolved::Alias(value)) => self.change(value, source, depth + 1, out),
            Some(Resolved::Types(_)) => match self.types_arg(expr) {
                Some((base, Role::Change)) => {
                    let (table, _) = &self.tables.by_name[base];
                    out.entry(table.clone()).or_default().union(OpSet {
                        insert: true,
                        update: true,
                        delete: true,
                        read: true,
                    });
                    Ok(())
                }
                _ => Err(shape()),
            },
            _ => Err(shape()),
        }
    }

    fn batch(&self, expr: &Expr, source: &str, out: &mut BTreeSet<String>) -> Result<(), String> {
        with_unquoted(expr, source, |expr, source| {
            let Expr::Subscript(sub) = expr else {
                return Err(format!(
                    "the parameter's type must be `walle.Batch[T]`, not `{}`",
                    text(expr, source)
                ));
            };
            if !self.is_sdk(&sub.value, "Batch") {
                return Err(format!(
                    "the parameter's type must be `walle.Batch[T]`, not `{}`",
                    text(expr, source)
                ));
            }
            let mut members = Vec::new();
            union_members(&sub.slice, &mut members);
            for m in members {
                match self.types_arg(m) {
                    Some((base, Role::Row)) => {
                        out.insert(self.tables.by_name[base].0.clone());
                    }
                    _ => {
                        return Err(format!(
                            "`walle.Batch[T]`: T must be a table's `<Name>` (or a union of them) \
                             from walle_types, not `{}`",
                            text(m, source)
                        ));
                    }
                }
            }
            Ok(())
        })?
    }
}

fn type_name(base: &str, role: Role) -> String {
    match role {
        Role::Row => base.to_owned(),
        Role::Key => format!("{base}Key"),
        Role::Update => format!("{base}Update"),
        Role::Change => format!("{base}Change"),
    }
}

/// Runs `f` on `expr`, or on the expression a string annotation holds (`"Insert[...]"`, with
/// its own source text).
fn with_unquoted<T>(
    expr: &Expr,
    source: &str,
    f: impl FnOnce(&Expr, &str) -> T,
) -> Result<T, String> {
    match expr {
        Expr::StringLiteral(s) => {
            let inner = s.value.to_str();
            let parsed = ruff_python_parser::parse_expression(inner)
                .map_err(|e| format!("annotation `{inner}`: {}", e.error))?;
            Ok(f(parsed.expr(), inner))
        }
        e => Ok(f(e, source)),
    }
}
