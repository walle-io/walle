//! `walle types generate`: the per-table types module of the tables a pipeline selects, for
//! writing and checking Python functions (plan 16c, P8). Each source has its own module,
//! `walle_types.<source>` (R30), so two sources' tables never collide.
//!
//! A table's columns come from the schema registry's latest version, else from a read-only
//! catalog read of the source; its replica identity (whether before images hold the full row)
//! from the catalog. [`stub_tables`] merges the two and is testable without a database. Each
//! table is then typed as a function receives it: through the `columns` rules of the pipelines
//! that select it ([`project_stubs`], the projection a pipeline's load uses, T5).
//! [`connect_and_run_types`] is the thin production wrapper.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use walle_core::SourceId;
use walle_core::schema::{Column, SchemaError, TableSchema};
use walle_python::stubs::{self, TableStub};
use walle_source_postgres::catalog::{PublishedTable, published_tables};
use walle_transform::{Transform, TransformConfig};

use crate::config::{Config, PipelineConfig};
use crate::run::RunError;
use crate::system::{PoolRole, Purpose, SystemDb};

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct TypesArgs {
    #[command(subcommand)]
    pub action: TypesAction,
}

#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum TypesAction {
    /// Print the Python types module (`walle_types.<source>`) of a pipeline's source.
    ///
    /// It covers the tables every pipeline on that source selects, so one module serves them
    /// all. Per table a row, key and update TypedDict and a `<Name>Change` alias. Each source has its
    /// own module: a function imports its pipeline's source's types (`from
    /// walle_types.<source> import ...`, the source id with every character other than a letter,
    /// digit or `_` as `_`). Columns come from the schema registry's latest version, else from
    /// the source's catalog; the replica identity from the catalog (read-only). Two tables that
    /// take one Python name are an error.
    ///
    /// Each table is typed as a function receives its changes: after the `columns` rules of the
    /// pipelines that select it (renamed, excluded, cast and computed columns). A table the given
    /// pipeline selects takes that pipeline's rules. Another pipeline's table that two pipelines
    /// shape differently is an error naming both: generate with `--pipeline` set to the one
    /// whose functions you are writing.
    Generate {
        /// Id of a pipeline (as in the config); its source's module is generated.
        #[arg(long)]
        pipeline: String,
        /// Write the module into this directory instead of stdout, as
        /// `<out>/walle_types/<source>.py` (with the package's `__init__.py`).
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum TypesError {
    #[error("unknown pipeline {0:?}")]
    UnknownPipeline(String),
    #[error(
        "pipeline {0} selects no table: none is in the schema registry or published by its source"
    )]
    NoTables(String),
    #[error("pipeline {pipeline}: {message}")]
    Tables { pipeline: String, message: String },
    #[error("pipeline {pipeline}: {message}")]
    Names { pipeline: String, message: String },
    #[error(
        "pipelines {first} and {second} shape {table} differently (their columns rules differ), so \
         one types module cannot serve both; generate one pipeline's view with --pipeline {first} \
         or --pipeline {second}"
    )]
    Conflict {
        table: String,
        first: String,
        second: String,
    },
    #[error(transparent)]
    Registry(#[from] SchemaError),
    #[error(transparent)]
    System(#[from] RunError),
    #[error("cannot write {path}: {error}")]
    WriteFile {
        path: PathBuf,
        error: std::io::Error,
    },
    #[error("cannot write output: {0}")]
    Io(#[from] std::io::Error),
}

/// Read the registry from the config's system DB and the catalog from the pipeline's source,
/// then write the module.
pub async fn connect_and_run_types(
    config: &Config,
    action: TypesAction,
    out: &mut dyn Write,
) -> Result<(), TypesError> {
    let TypesAction::Generate {
        pipeline,
        out: file,
    } = action;
    let p = config
        .pipelines
        .iter()
        .find(|p| p.id == pipeline)
        .ok_or_else(|| TypesError::UnknownPipeline(pipeline.clone()))?;
    let source = config
        .sources
        .iter()
        .find(|s| s.id == p.source)
        .expect("a loaded config's pipelines name configured sources");
    let selections = source_selections(config, &source.id)?;
    let chosen = p.id.clone();
    let registry = SystemDb::connect(config, Purpose::Cli)
        .await?
        .schemas(PoolRole::Api)
        .await?;
    let registered = registry.history(&SourceId(source.id.clone())).await?;
    let catalog = published_tables(&source.connection, &source.publication).await;
    let (tables, warnings) = stub_tables(registered, catalog, |namespace, table| {
        selections
            .iter()
            .any(|(_, s)| s.selects_table(namespace, table))
    });
    let tables = project_stubs(&source.id, &selections, &chosen, tables)?;
    for warning in warnings {
        tracing::warn!("source {}: {warning}", source.id);
    }
    if tables.is_empty() {
        return Err(TypesError::NoTables(pipeline));
    }
    let module = stubs::generate(&tables).map_err(|message| TypesError::Names {
        pipeline: pipeline.clone(),
        message,
    })?;
    match file {
        None => out.write_all(module.as_bytes())?,
        Some(dir) => {
            let path = write_package(&dir, &source.id, &module)?;
            writeln!(
                out,
                "wrote the types of {} table(s) to {} (import them from {})",
                tables.len(),
                path.display(),
                stubs::module_name(&source.id)
            )?;
        }
    }
    Ok(())
}

/// The table selection and `columns` rules of every pipeline on `source_id`, by pipeline id
/// ([`pipeline_columns`]): a source's types module covers the union of its pipelines' tables, so
/// writing it for one pipeline never drops another's types (each pipeline's functions are still
/// checked at load against its own tables).
pub fn source_selections(
    config: &Config,
    source_id: &str,
) -> Result<Vec<(String, Transform)>, TypesError> {
    config
        .pipelines
        .iter()
        .filter(|p| p.source == source_id)
        .map(|p| {
            pipeline_columns(p)
                .map(|t| (p.id.clone(), t))
                .map_err(|message| TypesError::Tables {
                    pipeline: p.id.clone(),
                    message,
                })
        })
        .collect()
}

/// `pipeline`'s table selection and `columns` rules, compiled as the worker compiles them (its
/// filter and route play no part in a change's schema): what [`Transform::project_schema`] needs
/// to type a table as the pipeline's functions receive it. Load ([`crate::python`]) and
/// `walle types generate` both project through it.
pub fn pipeline_columns(pipeline: &PipelineConfig) -> Result<Transform, String> {
    Transform::compile(
        &TransformConfig {
            filter: None,
            route: Default::default(),
            ..pipeline.transform_config()
        },
        &[],
    )
    .map_err(|e| e.to_string())
}

/// `stubs` (of `source_id`) with each table's columns as a function receives them: through the
/// `columns` rules of `chosen` when it selects the table, else of the pipelines (`selections`)
/// that select it, which must agree ([`TypesError::Conflict`] names two that do not).
pub fn project_stubs(
    source_id: &str,
    selections: &[(String, Transform)],
    chosen: &str,
    stubs: Vec<TableStub>,
) -> Result<Vec<TableStub>, TypesError> {
    stubs
        .into_iter()
        .map(|mut stub| {
            let schema = std::sync::Arc::new(TableSchema {
                source_id: SourceId(source_id.to_owned()),
                namespace: stub.namespace.clone(),
                table: stub.table.clone(),
                version: 0,
                columns: std::mem::take(&mut stub.columns),
                first_position: walle_core::Position::postgres(0, 0),
                last_position: walle_core::Position::postgres(0, 0),
            });
            let selecting: Vec<&(String, Transform)> = selections
                .iter()
                .filter(|(_, t)| t.selects_table(&stub.namespace, &stub.table))
                .collect();
            let chosen_one: Vec<&(String, Transform)> = selecting
                .iter()
                .copied()
                .filter(|(id, _)| id == chosen)
                .collect();
            let views = if chosen_one.is_empty() {
                selecting
            } else {
                chosen_one
            };
            let mut first: Option<(&str, Vec<Column>)> = None;
            for (id, transform) in views {
                let columns = transform
                    .project_schema(&schema)
                    .map_err(|message| TypesError::Tables {
                        pipeline: id.clone(),
                        message: format!("{}.{}: {message}", stub.namespace, stub.table),
                    })?
                    .columns
                    .clone();
                match &first {
                    None => first = Some((id, columns)),
                    Some((other, seen)) if *seen != columns => {
                        return Err(TypesError::Conflict {
                            table: format!("{}.{}", stub.namespace, stub.table),
                            first: (*other).to_owned(),
                            second: id.clone(),
                        });
                    }
                    Some(_) => {}
                }
            }
            stub.columns = first.map_or_else(|| schema.columns.clone(), |(_, c)| c);
            Ok(stub)
        })
        .collect()
}

/// Writes `module`, `source_id`'s types, as `<dir>/walle_types/<source>.py` (R30), creating the
/// package (an empty `__init__.py`, kept if there is one) and leaving other sources' modules
/// alone. Returns the module's path.
pub fn write_package(dir: &Path, source_id: &str, module: &str) -> Result<PathBuf, TypesError> {
    let name = stubs::module_name(source_id);
    let (package, sub) = name.split_once('.').expect("walle_types.<source>");
    let package = dir.join(package);
    let failed = |path: &Path| {
        let path = path.to_owned();
        move |error| TypesError::WriteFile { path, error }
    };
    std::fs::create_dir_all(&package).map_err(failed(&package))?;
    let init = package.join("__init__.py");
    if !init.exists() {
        std::fs::write(&init, "").map_err(failed(&init))?;
    }
    let path = package.join(format!("{sub}.py"));
    std::fs::write(&path, module).map_err(failed(&path))?;
    Ok(path)
}

/// The tables `selects` keeps, among those `registered` (a source's [schema
/// history](walle_core::schema::SchemaRegistry::history)) or in `catalog` (its published tables, or why they could
/// not be read), sorted by namespace and table. Columns are the registry's latest version, else
/// the catalog's; `full_identity` is the catalog's, else `false` (before images typed key-only).
/// Also returns a warning for each gap.
pub fn stub_tables(
    registered: Vec<TableSchema>,
    catalog: Result<Vec<PublishedTable>, String>,
    selects: impl Fn(&str, &str) -> bool,
) -> (Vec<TableStub>, Vec<String>) {
    let mut warnings = Vec::new();
    let catalog: BTreeMap<(String, String), PublishedTable> = match catalog {
        Ok(tables) => tables
            .into_iter()
            .map(|t| ((t.namespace.clone(), t.table.clone()), t))
            .collect(),
        Err(e) => {
            warnings.push(format!(
                "cannot read the catalog ({e}); only tables in the schema registry are typed, \
                 and their before images as the key only"
            ));
            BTreeMap::new()
        }
    };
    let catalog_read = warnings.is_empty();
    // The history is ordered by version: the last one per table is the latest.
    let mut latest: BTreeMap<(String, String), Vec<Column>> = BTreeMap::new();
    for schema in registered {
        latest.insert((schema.namespace, schema.table), schema.columns);
    }
    let mut names: Vec<&(String, String)> = latest.keys().chain(catalog.keys()).collect();
    names.sort();
    names.dedup();
    let mut tables = Vec::new();
    for name @ (namespace, table) in names {
        if !selects(namespace, table) {
            continue;
        }
        let published = catalog.get(name);
        if published.is_none() && catalog_read {
            warnings.push(format!(
                "{namespace}.{table} is in the schema registry but not published now; its before \
                 images are typed as the key only"
            ));
        }
        let columns = match latest.get(name) {
            Some(columns) => columns.clone(),
            None => published.map(|p| p.columns.clone()).unwrap_or_default(),
        };
        tables.push(TableStub {
            namespace: namespace.clone(),
            table: table.clone(),
            columns,
            full_identity: published.is_some_and(|p| p.full_identity),
        });
    }
    (tables, warnings)
}

#[cfg(test)]
mod tests {
    use walle_core::Position;

    use super::*;

    fn col(name: &str, type_name: &str, key: Option<u16>) -> Column {
        Column {
            name: name.into(),
            type_name: type_name.into(),
            nullable: false,
            key_ordinal: key,
            source: serde_json::Value::Null,
        }
    }

    fn registered(namespace: &str, table: &str, version: u32, columns: Vec<Column>) -> TableSchema {
        TableSchema {
            source_id: SourceId::from("src"),
            namespace: namespace.into(),
            table: table.into(),
            version,
            columns,
            first_position: Position::postgres(1, 0),
            last_position: Position::postgres(1, 0),
        }
    }

    fn published(namespace: &str, table: &str, columns: Vec<Column>, full: bool) -> PublishedTable {
        PublishedTable {
            namespace: namespace.into(),
            table: table.into(),
            columns,
            full_identity: full,
        }
    }

    fn all(_: &str, _: &str) -> bool {
        true
    }

    /// An unknown pipeline fails before anything connects (the system DB here is unreachable).
    #[tokio::test]
    async fn unknown_pipeline_fails_before_connecting() {
        let config = Config::parse_with_env(
            "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - { id: p1, source: main, sink: { kind: stdout } }
",
            |_| None,
        )
        .unwrap();
        let mut out = Vec::new();
        let err = connect_and_run_types(
            &config,
            TypesAction::Generate {
                pipeline: "nope".into(),
                out: None,
            },
            &mut out,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, TypesError::UnknownPipeline(ref p) if p == "nope"),
            "{err}"
        );
        assert_eq!(err.to_string(), "unknown pipeline \"nope\"");
        assert!(out.is_empty());
    }

    #[test]
    fn registry_first_catalog_for_the_rest_and_for_identity() {
        let (tables, warnings) = stub_tables(
            vec![
                registered("public", "orders", 1, vec![col("id", "int4", Some(1))]),
                registered(
                    "public",
                    "orders",
                    2,
                    vec![col("id", "int4", Some(1)), col("note", "text", None)],
                ),
            ],
            Ok(vec![
                // The catalog is newer (a column added, no change since): the registry wins.
                published(
                    "public",
                    "orders",
                    vec![col("id", "int4", Some(1)), col("x", "int4", None)],
                    true,
                ),
                published("audit", "events", vec![col("id", "int8", Some(1))], false),
            ]),
            all,
        );
        assert_eq!(warnings, Vec::<String>::new());
        assert_eq!(
            tables,
            [
                TableStub {
                    namespace: "audit".into(),
                    table: "events".into(),
                    columns: vec![col("id", "int8", Some(1))],
                    full_identity: false,
                },
                TableStub {
                    namespace: "public".into(),
                    table: "orders".into(),
                    columns: vec![col("id", "int4", Some(1)), col("note", "text", None)],
                    full_identity: true,
                },
            ]
        );
    }

    #[test]
    fn selection_applies_to_both_sources() {
        let (tables, _) = stub_tables(
            vec![registered("public", "a", 1, vec![])],
            Ok(vec![published("public", "b", vec![], false)]),
            |_, table| table == "b",
        );
        let names: Vec<_> = tables.iter().map(|t| t.table.as_str()).collect();
        assert_eq!(names, ["b"]);
    }

    #[test]
    fn unreadable_catalog_types_the_registry_tables_key_only() {
        let (tables, warnings) = stub_tables(
            vec![registered(
                "public",
                "orders",
                1,
                vec![col("id", "int4", Some(1))],
            )],
            Err("cannot connect: refused".into()),
            all,
        );
        assert_eq!(tables.len(), 1);
        assert!(!tables[0].full_identity);
        assert_eq!(
            warnings,
            [
                "cannot read the catalog (cannot connect: refused); only tables in the schema \
              registry are typed, and their before images as the key only"
            ]
        );
    }

    #[test]
    fn registered_but_unpublished_table_is_typed_with_a_warning() {
        let (tables, warnings) = stub_tables(
            vec![registered(
                "public",
                "gone",
                1,
                vec![col("id", "int4", Some(1))],
            )],
            Ok(vec![]),
            all,
        );
        assert_eq!(tables.len(), 1);
        assert_eq!(
            warnings,
            [
                "public.gone is in the schema registry but not published now; its before images are \
              typed as the key only"
            ]
        );
    }

    /// R30: each source's module goes to its own file of one `walle_types` package; writing a
    /// second source keeps the first's module and the package's `__init__.py`.
    #[test]
    fn out_writes_one_module_per_source() {
        let dir = tempfile::tempdir().unwrap();
        let main = write_package(dir.path(), "main", "# main\n").unwrap();
        assert_eq!(main, dir.path().join("walle_types/main.py"));
        std::fs::write(dir.path().join("walle_types/__init__.py"), "# kept\n").unwrap();
        let other = write_package(dir.path(), "pg-2", "# pg-2\n").unwrap();
        assert_eq!(other, dir.path().join("walle_types/pg_2.py"));
        let read = |p: &str| std::fs::read_to_string(dir.path().join(p)).unwrap();
        assert_eq!(read("walle_types/main.py"), "# main\n");
        assert_eq!(read("walle_types/pg_2.py"), "# pg-2\n");
        assert_eq!(read("walle_types/__init__.py"), "# kept\n");
    }

    /// A source's module covers the union of the tables its pipelines select; another source's
    /// pipelines do not count.
    #[test]
    fn a_source_s_module_covers_every_pipeline_on_it() {
        let config = Config::parse_with_env(
            "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
  - { id: crm, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/crm', publication: pub }
pipelines:
  - { id: p1, source: main, sink: { kind: stdout }, tables: { include: [public.orders] } }
  - { id: p2, source: main, sink: { kind: stdout }, tables: { include: [public.items] } }
  - { id: p3, source: crm, sink: { kind: stdout }, tables: { include: [public.leads] } }
",
            |_| None,
        )
        .unwrap();
        let selections = source_selections(&config, "main").unwrap();
        let (tables, _) = stub_tables(
            ["orders", "items", "leads", "other"]
                .iter()
                .map(|t| registered("public", t, 1, vec![col("id", "int4", Some(1))]))
                .collect(),
            Ok(Vec::new()),
            |namespace, table| {
                selections
                    .iter()
                    .any(|(_, s)| s.selects_table(namespace, table))
            },
        );
        let names: Vec<&str> = tables.iter().map(|t| t.table.as_str()).collect();
        assert_eq!(names, ["items", "orders"]);
    }

    /// Three pipelines on `main`: p1 renames `orders.note` to `memo`, p2 excludes it, p3 selects
    /// only `items`.
    fn projecting_config() -> Config {
        Config::parse_with_env(
            "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: stdout }
    tables: { include: [public.orders] }
    columns: [{ tables: [public.orders], rename: { note: memo } }]
  - id: p2
    source: main
    sink: { kind: stdout }
    tables: { include: [public.orders] }
    columns: [{ tables: [public.orders], exclude: [note] }]
  - { id: p3, source: main, sink: { kind: stdout }, tables: { include: [public.items] } }
",
            |_| None,
        )
        .unwrap()
    }

    /// The source's tables, unprojected: `orders (id, note)` and `items (id)`.
    fn main_stubs(config: &Config) -> (Vec<(String, Transform)>, Vec<TableStub>) {
        let selections = source_selections(config, "main").unwrap();
        let (tables, _) = stub_tables(
            vec![
                registered(
                    "public",
                    "orders",
                    1,
                    vec![col("id", "int4", Some(1)), col("note", "text", None)],
                ),
                registered("public", "items", 1, vec![col("id", "int4", Some(1))]),
            ],
            Ok(Vec::new()),
            |namespace, table| {
                selections
                    .iter()
                    .any(|(_, s)| s.selects_table(namespace, table))
            },
        );
        (selections, tables)
    }

    fn names(stub: &TableStub) -> Vec<&str> {
        stub.columns.iter().map(|c| c.name.as_str()).collect()
    }

    /// I2: the generated types are the projected ones, through the pipeline's `columns` rules,
    /// as its load types them; a table no rule matches keeps its columns.
    #[test]
    fn generate_projects_through_the_pipeline_s_columns_rules() {
        let config = projecting_config();
        let (selections, tables) = main_stubs(&config);
        let p1 = project_stubs("main", &selections, "p1", tables).unwrap();
        let orders = p1.iter().find(|t| t.table == "orders").unwrap();
        assert_eq!(names(orders), ["id", "memo"]);
        let items = p1.iter().find(|t| t.table == "items").unwrap();
        assert_eq!(names(items), ["id"]);
    }

    /// `--pipeline` picks the view of a table that pipelines shape differently: p1 and p2
    /// disagree on `orders`, and each gets its own.
    #[test]
    fn generate_with_pipeline_emits_that_pipeline_s_view() {
        let config = projecting_config();
        let (selections, tables) = main_stubs(&config);
        let p1 = project_stubs("main", &selections, "p1", tables.clone()).unwrap();
        let orders = p1.iter().find(|t| t.table == "orders").unwrap();
        assert_eq!(names(orders), ["id", "memo"]);
        let p2 = project_stubs("main", &selections, "p2", tables).unwrap();
        let orders = p2.iter().find(|t| t.table == "orders").unwrap();
        assert_eq!(names(orders), ["id"]);
        let items = p2.iter().find(|t| t.table == "items").unwrap();
        assert_eq!(names(items), ["id"]);
    }

    /// Two pipelines that shape one table differently, neither of them the one given: refused,
    /// naming both and the table, and pointing at `--pipeline`.
    #[test]
    fn generate_refuses_conflicting_projections() {
        let config = projecting_config();
        let (selections, tables) = main_stubs(&config);
        let err = project_stubs("main", &selections, "p3", tables).unwrap_err();
        assert_eq!(
            err.to_string(),
            "pipelines p1 and p2 shape public.orders differently (their columns rules differ), \
             so one types module cannot serve both; generate one pipeline's view with --pipeline \
             p1 or --pipeline p2"
        );
    }
}
