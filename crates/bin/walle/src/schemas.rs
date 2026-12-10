//! `walle schemas`: operator commands over a source's registered table schema history.
//!
//! [`run_schemas`] works against any [`SchemaRegistry`] and writes to any [`Write`], so it is
//! testable without a database. [`connect_and_run_schemas`] is the thin production wrapper.

use std::io::Write;

use crate::config::Config;
use crate::run::RunError;
use crate::system::{PoolRole, Purpose, SystemDb};
use walle_core::SourceId;
use walle_core::schema::{SchemaError, SchemaRegistry};

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct SchemasArgs {
    #[command(subcommand)]
    pub action: SchemasAction,
}

#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum SchemasAction {
    /// Drop one table's schema versions from the history the reader seeds from, so its next start
    /// decodes the table with the current catalog schema only. The escape for a column dropped
    /// and re-added under the same name (run it with walle stopped, after the DDL); changes of the
    /// table written before the DDL and still unacknowledged may then decode into the wrong
    /// columns. Not an escape when the reader cannot reconstruct a column set after several DDL
    /// statements (see the known limitations in the documentation).
    Forget {
        /// Id of the source (as in the config).
        #[arg(long)]
        source: String,
        /// The table as `<namespace>.<table>`, e.g. `public.items`.
        #[arg(long)]
        table: String,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum SchemasError {
    #[error("unknown source {0:?}")]
    UnknownSource(String),
    #[error("--table must be <namespace>.<table>, got {0:?}")]
    InvalidTable(String),
    #[error(transparent)]
    Registry(#[from] SchemaError),
    #[error(transparent)]
    System(#[from] RunError),
    #[error("cannot write output: {0}")]
    Io(#[from] std::io::Error),
}

/// Connect to the config's system DB and run `action` against its schema registry.
pub async fn connect_and_run_schemas(
    config: &Config,
    action: SchemasAction,
    out: &mut dyn Write,
) -> Result<(), SchemasError> {
    let registry = SystemDb::connect(config, Purpose::Cli)
        .await?
        .schemas(PoolRole::Api)
        .await?;
    let sources: Vec<String> = config.sources.iter().map(|s| s.id.clone()).collect();
    run_schemas(registry.as_ref(), &sources, action, out).await
}

/// Run `action` against `registry`; `sources` are the configured source ids.
pub async fn run_schemas(
    registry: &dyn SchemaRegistry,
    sources: &[String],
    action: SchemasAction,
    out: &mut dyn Write,
) -> Result<(), SchemasError> {
    match action {
        SchemasAction::Forget { source, table } => {
            if !sources.contains(&source) {
                return Err(SchemasError::UnknownSource(source));
            }
            let (namespace, name) = table
                .split_once('.')
                .filter(|(n, t)| !n.is_empty() && !t.is_empty())
                .ok_or_else(|| SchemasError::InvalidTable(table.clone()))?;
            let forgotten = registry
                .forget(&SourceId(source.clone()), namespace, name)
                .await?;
            writeln!(
                out,
                "forgot {forgotten} schema version(s) of {table} (source {source})"
            )?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use walle_core::Position;
    use walle_core::schema::{Column, NewSchema};
    use walle_testkit::MemorySchemaRegistry;

    use super::*;

    fn schema(table: &str) -> NewSchema {
        NewSchema {
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: table.into(),
            columns: vec![Column {
                name: "id".into(),
                type_name: "int4".into(),
                nullable: false,
                key_ordinal: Some(1),
                source: serde_json::json!({"attnum": 1, "type_oid": 23, "typmod": -1}),
            }],
            first_position: Position::postgres(1, 0),
        }
    }

    fn forget(source: &str, table: &str) -> SchemasAction {
        SchemasAction::Forget {
            source: source.into(),
            table: table.into(),
        }
    }

    #[tokio::test]
    async fn forget_drops_that_tables_history() {
        let registry = MemorySchemaRegistry::new();
        registry.register(schema("items")).await.unwrap();
        registry.register(schema("other")).await.unwrap();
        let mut out = Vec::new();
        run_schemas(
            &registry,
            &["src".into()],
            forget("src", "public.items"),
            &mut out,
        )
        .await
        .expect("forget");
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "forgot 1 schema version(s) of public.items (source src)\n"
        );
        let left: Vec<String> = registry
            .history(&SourceId::from("src"))
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.table)
            .collect();
        assert_eq!(left, ["other"]);
    }

    #[tokio::test]
    async fn forget_rejects_unknown_source_and_unqualified_table() {
        let registry = MemorySchemaRegistry::new();
        let sources = ["src".to_owned()];
        let mut out = Vec::new();
        let err = run_schemas(&registry, &sources, forget("nope", "public.t"), &mut out)
            .await
            .unwrap_err();
        assert!(
            matches!(err, SchemasError::UnknownSource(ref s) if s == "nope"),
            "{err}"
        );
        for table in ["items", ".items", "public."] {
            let err = run_schemas(&registry, &sources, forget("src", table), &mut out)
                .await
                .unwrap_err();
            assert!(
                matches!(err, SchemasError::InvalidTable(_)),
                "{table}: {err}"
            );
        }
    }
}
