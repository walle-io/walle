//! Per-pipeline filtering, projection and routing, applied by the worker before the sink.

mod cel;
mod columns;
mod config;
mod glob;

pub use config::{ColumnRule, CompileError, OnTransformError, TableSelection, TransformConfig};

use std::sync::Arc;

use glob::Glob;
use walle_core::{Change, Op, RouteField};

/// Why a change was filtered out; the `walle.filtered` metric's `reason` label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterReason {
    Table,
    Op,
    Filter,
}

impl FilterReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Op => "op",
            Self::Filter => "filter",
        }
    }
}

/// The transform stage that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Filter,
    Route,
    Columns,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Filter => "filter",
            Self::Route => "route",
            Self::Columns => "columns",
        }
    }
}

/// A transform that could not be applied to one change.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{}: {message}", stage.as_str())]
pub struct TransformError {
    pub stage: Stage,
    pub message: String,
}

/// What the transform decided for one change.
// `Deliver` is the hot path and moves the change by value; boxing it would cost an allocation.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum Verdict {
    Deliver(Change),
    Filtered(FilterReason),
    Failed(TransformError),
}

/// Per-partition transform state: the projection cache and the WARN-once memory. Single-threaded
/// (`&mut self`); the shared, immutable [`Transform`] sits behind an `Arc`.
pub struct Runner {
    transform: Arc<Transform>,
    columns: columns::Cache,
}

impl Runner {
    /// Applies the transform to `change`, whose schema is resolved (or `None`). Order: table and
    /// op selection, then filter, route (both with source names, R2), then column projection.
    pub fn apply(&mut self, change: Change) -> Verdict {
        if let Err(reason) = self.transform.selects(&change) {
            return Verdict::Filtered(reason);
        }
        let mut change = change;
        if let Some(cel) = &self.transform.cel {
            match cel.apply(&change) {
                Ok(cel::Outcome::Filtered) => return Verdict::Filtered(FilterReason::Filter),
                Ok(cel::Outcome::Deliver(route)) => {
                    if let Some(route) = route {
                        change.route = Some(Arc::new(route));
                    }
                }
                Err(err) => return Verdict::Failed(err),
            }
        }
        match self.columns.apply(&self.transform.columns, change) {
            Ok(change) => Verdict::Deliver(change),
            Err(err) => Verdict::Failed(err),
        }
    }
}

/// A compiled pipeline transform.
#[derive(Debug)]
pub struct Transform {
    include: Option<Vec<Glob>>,
    exclude: Vec<Glob>,
    ops: Option<Vec<Op>>,
    columns: Vec<columns::Rule>,
    cel: Option<cel::Cel>,
    on_transform_error: OnTransformError,
}

pub(crate) fn matches_nothing(field: &str) -> CompileError {
    CompileError {
        field: field.into(),
        message: "matches nothing; omit the field to select all".into(),
    }
}

pub(crate) fn compile_globs(patterns: &[String], field: &str) -> Result<Vec<Glob>, CompileError> {
    patterns
        .iter()
        .enumerate()
        .map(|(i, p)| {
            Glob::parse(p).map_err(|message| CompileError {
                field: format!("{field}[{i}]"),
                message,
            })
        })
        .collect()
}

impl Transform {
    pub fn identity() -> Transform {
        Transform {
            include: None,
            exclude: Vec::new(),
            ops: None,
            columns: Vec::new(),
            cel: None,
            on_transform_error: OnTransformError::default(),
        }
    }

    pub fn compile(
        config: &TransformConfig,
        route_fields: &[RouteField],
    ) -> Result<Transform, CompileError> {
        if config
            .tables
            .include
            .as_deref()
            .is_some_and(<[_]>::is_empty)
        {
            return Err(matches_nothing("tables.include"));
        }
        if config.ops.as_deref().is_some_and(<[_]>::is_empty) {
            return Err(matches_nothing("ops"));
        }
        let include = config
            .tables
            .include
            .as_deref()
            .map(|p| compile_globs(p, "tables.include"))
            .transpose()?;
        let exclude = compile_globs(&config.tables.exclude, "tables.exclude")?;
        let cel = cel::Cel::compile(config.filter.as_deref(), &config.route, route_fields)?;
        let columns = columns::compile(&config.columns)?;
        Ok(Transform {
            include,
            exclude,
            ops: config.ops.clone(),
            columns,
            cel,
            on_transform_error: config.on_transform_error,
        })
    }

    /// Whether this transform leaves every change untouched.
    pub fn is_identity(&self) -> bool {
        self.include.is_none()
            && self.exclude.is_empty()
            && self.ops.is_none()
            && self.columns.is_empty()
            && self.cel.is_none()
    }

    /// A fresh per-partition runner.
    pub fn runner(self: &Arc<Self>) -> Runner {
        Runner {
            transform: Arc::clone(self),
            columns: columns::Cache::default(),
        }
    }

    /// Whether a route expression reads anything but `source`, `schema`, `table` and `key`: such
    /// routes can differ between the changes of one key (R8).
    pub fn route_may_split_keys(&self) -> bool {
        self.cel
            .as_ref()
            .is_some_and(cel::Cel::route_may_split_keys)
    }

    pub fn on_transform_error(&self) -> OnTransformError {
        self.on_transform_error
    }

    /// Whether changes of `namespace.table` pass the pipeline's table selection (the include and
    /// exclude globs); op selection is not looked at.
    pub fn selects_table(&self, namespace: &str, table: &str) -> bool {
        let included = self
            .include
            .as_ref()
            .is_none_or(|globs| globs.iter().any(|g| g.matches(namespace, table)));
        included && !self.exclude.iter().any(|g| g.matches(namespace, table))
    }

    /// Table and op selection only: needs no schema. `Err(reason)` means filtered.
    pub fn selects(&self, change: &Change) -> Result<(), FilterReason> {
        if !self.selects_table(&change.namespace, &change.table) {
            return Err(FilterReason::Table);
        }
        if self
            .ops
            .as_ref()
            .is_some_and(|ops| !ops.contains(&change.op))
        {
            return Err(FilterReason::Op);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use walle_core::{Origin, Position, Row, SourceId};

    fn change(ns: &str, table: &str, op: Op) -> Change {
        Change {
            source_id: SourceId::from("src"),
            namespace: ns.into(),
            table: table.into(),
            op,
            key: Row(vec![]),
            before: None,
            after: None,
            changed_cols: None,
            schema_version: 1,
            position: Position::from_bytes(Bytes::from_static(b"\x01")),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema: None,
            trace: None,
            route: None,
        }
    }

    fn tables(include: Option<&[&str]>, exclude: &[&str]) -> TransformConfig {
        TransformConfig {
            tables: TableSelection {
                include: include.map(|v| v.iter().map(|s| s.to_string()).collect()),
                exclude: exclude.iter().map(|s| s.to_string()).collect(),
            },
            ..Default::default()
        }
    }

    #[test]
    fn include_and_exclude_exclude_wins() {
        let t = Transform::compile(&tables(Some(&["public.*"]), &["public.*_audit"]), &[]).unwrap();
        assert_eq!(t.selects(&change("public", "users", Op::Insert)), Ok(()));
        assert_eq!(
            t.selects(&change("public", "users_audit", Op::Insert)),
            Err(FilterReason::Table)
        );
        assert_eq!(
            t.selects(&change("sales", "x", Op::Insert)),
            Err(FilterReason::Table)
        );
    }

    #[test]
    fn selects_table_matches_globs() {
        let t = Transform::compile(&tables(Some(&["public.*"]), &["public.*_audit"]), &[]).unwrap();
        assert!(t.selects_table("public", "users"));
        assert!(!t.selects_table("public", "users_audit"));
        assert!(!t.selects_table("sales", "x"));
        let all = Transform::compile(&tables(None, &[]), &[]).unwrap();
        assert!(all.selects_table("any", "thing"));
    }

    #[test]
    fn no_include_means_all() {
        let t = Transform::compile(&tables(None, &["a.b"]), &[]).unwrap();
        assert_eq!(t.selects(&change("x", "y", Op::Delete)), Ok(()));
        assert_eq!(
            t.selects(&change("a", "b", Op::Delete)),
            Err(FilterReason::Table)
        );
    }

    #[test]
    fn ops_filter() {
        let cfg = TransformConfig {
            ops: Some(vec![Op::Insert]),
            ..Default::default()
        };
        let t = Transform::compile(&cfg, &[]).unwrap();
        assert_eq!(t.selects(&change("p", "u", Op::Insert)), Ok(()));
        assert_eq!(
            t.selects(&change("p", "u", Op::Update)),
            Err(FilterReason::Op)
        );
        assert_eq!(FilterReason::Op.as_str(), "op");
        assert_eq!(FilterReason::Table.as_str(), "table");
        assert_eq!(FilterReason::Filter.as_str(), "filter");
    }

    #[test]
    fn table_reason_wins_over_op() {
        let mut cfg = tables(Some(&["a.*"]), &[]);
        cfg.ops = Some(vec![Op::Insert]);
        let t = Transform::compile(&cfg, &[]).unwrap();
        assert_eq!(
            t.selects(&change("b", "x", Op::Update)),
            Err(FilterReason::Table)
        );
    }

    #[test]
    fn compile_error_names_field() {
        let err = Transform::compile(&tables(None, &["users"]), &[]).unwrap_err();
        assert_eq!(err.field, "tables.exclude[0]");
        assert!(err.message.contains("schema-qualified"));
        let err = Transform::compile(&tables(Some(&["a.b", "c.d.e"]), &[]), &[]).unwrap_err();
        assert_eq!(err.field, "tables.include[1]");
    }

    #[test]
    fn filter_compiles_and_route_needs_declared_fields() {
        let cfg = TransformConfig {
            filter: Some("true".into()),
            ..Default::default()
        };
        assert!(!Transform::compile(&cfg, &[]).unwrap().is_identity());
        let cfg = TransformConfig {
            route: [("topic".to_string(), "'x'".to_string())].into(),
            ..Default::default()
        };
        assert_eq!(
            Transform::compile(&cfg, &[]).unwrap_err().field,
            "route.topic"
        );
    }

    #[test]
    fn empty_selections_are_compile_errors() {
        let cfg = TransformConfig {
            ops: Some(vec![]),
            ..Default::default()
        };
        let err = Transform::compile(&cfg, &[]).unwrap_err();
        assert_eq!(err.field, "ops");
        assert_eq!(err.message, "matches nothing; omit the field to select all");
        let err = Transform::compile(&tables(Some(&[]), &[]), &[]).unwrap_err();
        assert_eq!(err.field, "tables.include");
        assert_eq!(err.message, "matches nothing; omit the field to select all");
    }

    #[test]
    fn identity_is_identity() {
        assert!(
            Transform::compile(&TransformConfig::default(), &[])
                .unwrap()
                .is_identity()
        );
        assert!(Transform::identity().is_identity());
        assert!(
            !Transform::compile(&tables(Some(&["a.b"]), &[]), &[])
                .unwrap()
                .is_identity()
        );
    }
}
