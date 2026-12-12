//! Per-pipeline filtering, projection and routing, applied by the worker before the sink.

mod cel;
mod columns;
mod config;
mod glob;
mod shape;

pub use config::{
    CastType, ColumnRule, CompileError, ExplodeSpec, HashSpec, MaskSpec, OnTransformError, Secret,
    TableSelection, TransformConfig,
};

use std::sync::Arc;
use std::time::Duration;

use glob::Glob;
use walle_core::{Change, Op, RouteField};

/// Why a change was filtered out; the `walle.filtered` metric's `reason` label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterReason {
    Table,
    Op,
    Filter,
    /// A column rule's `drop_if` was true.
    DropIf,
    /// A column rule's `explode` returned an empty list.
    ExplodeEmpty,
}

impl FilterReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Op => "op",
            Self::Filter => "filter",
            Self::DropIf => "drop_if",
            Self::ExplodeEmpty => "explode_empty",
        }
    }
}

/// The transform stage that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Filter,
    Route,
    Columns,
    /// A `compute`, `drop_if` or `explode` expression of a column rule.
    Compute,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Filter => "filter",
            Self::Route => "route",
            Self::Columns => "columns",
            Self::Compute => "compute",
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

/// The changes one input change becomes, in order, each with its `output_index` (0, 1, ...).
/// `One` is the common case and allocates nothing; `Many` holds two or more.
// `One` is the hot path and holds the change by value; boxing it would cost an allocation.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum Outputs {
    One(Change),
    Many(Vec<Change>),
}

impl Outputs {
    /// `changes`, at least one, with `output_index` set to each one's position; `One` when there
    /// is exactly one.
    pub(crate) fn indexed(mut changes: Vec<Change>) -> Outputs {
        for (i, change) in changes.iter_mut().enumerate() {
            change.output_index = u32::try_from(i).expect("fewer than 2^32 outputs");
        }
        if changes.len() == 1 {
            Outputs::One(changes.pop().expect("one change"))
        } else {
            assert!(!changes.is_empty(), "at least one output");
            Outputs::Many(changes)
        }
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    /// Always false: there is at least one output.
    pub fn is_empty(&self) -> bool {
        false
    }

    pub fn as_slice(&self) -> &[Change] {
        match self {
            Self::One(change) => std::slice::from_ref(change),
            Self::Many(changes) => changes,
        }
    }

    pub fn as_mut_slice(&mut self) -> &mut [Change] {
        match self {
            Self::One(change) => std::slice::from_mut(change),
            Self::Many(changes) => changes,
        }
    }
}

impl IntoIterator for Outputs {
    type Item = Change;
    type IntoIter = IntoIter;

    fn into_iter(self) -> IntoIter {
        IntoIter(match self {
            Self::One(change) => Iter::One(Some(change)),
            Self::Many(changes) => Iter::Many(changes.into_iter()),
        })
    }
}

/// The outputs of an [`Outputs`], in order.
#[derive(Debug)]
pub struct IntoIter(Iter);

// As `Outputs`: no allocation for one output.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
enum Iter {
    One(Option<Change>),
    Many(std::vec::IntoIter<Change>),
}

impl Iterator for IntoIter {
    type Item = Change;

    fn next(&mut self) -> Option<Change> {
        match &mut self.0 {
            Iter::One(change) => change.take(),
            Iter::Many(changes) => changes.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = match &self.0 {
            Iter::One(change) => usize::from(change.is_some()),
            Iter::Many(changes) => changes.len(),
        };
        (n, Some(n))
    }
}

impl ExactSizeIterator for IntoIter {}

/// What the transform decided for one change.
// `Deliver` is the hot path and moves the change by value; boxing it would cost an allocation.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum Verdict {
    Deliver(Outputs),
    Filtered(FilterReason),
    Failed(TransformError),
}

/// Per-partition transform state: the projection cache, the WARN-once memory and the per-rule
/// stats. Single-threaded (`&mut self`); the shared, immutable [`Transform`] sits behind an `Arc`.
pub struct Runner {
    transform: Arc<Transform>,
    columns: columns::Cache,
    /// By column rule index.
    stats: Vec<columns::RuleStats>,
}

impl Runner {
    /// Applies the transform to `change`, whose schema is resolved (or `None`). Order: table and
    /// op selection; the filter (on the change as read, R2); the matching column rule's steps,
    /// ending with `drop_if` and `explode`; then the route. Route expressions read the change as
    /// read (R2) and the output as `out`.
    ///
    /// A route that never reads `out` is the same for every output, so it is evaluated once, on
    /// the change as read, before the column rule, and every output shares it. A change failing
    /// both that route and its column rule then fails with stage `route`, as before `out`
    /// existed. A route reading `out` is evaluated per output, after the column rule: there the
    /// column rule's error comes first.
    pub fn apply(&mut self, change: Change) -> Verdict {
        if let Err(reason) = self.transform.selects(&change) {
            return Verdict::Filtered(reason);
        }
        let cel = self.transform.cel.as_ref();
        if let Some(cel) = cel {
            match cel.filter(&change) {
                Ok(true) => {}
                Ok(false) => return Verdict::Filtered(FilterReason::Filter),
                Err(err) => return Verdict::Failed(err),
            }
        }
        let route = cel.filter(|c| c.has_route());
        let per_output = route.filter(|c| c.route_reads_out());
        // An `out`-free route reads only the change as read: evaluated here, it needs no copy.
        let shared = match route.filter(|_| per_output.is_none()) {
            Some(cel) => match cel.route(&change, &change) {
                Ok(route) => route.map(Arc::new),
                Err(err) => return Verdict::Failed(err),
            },
            None => None,
        };
        let route_reads_rows = per_output.is_some_and(cel::Cel::route_reads_rows);
        let shaped = match self.columns.apply(
            &self.transform.columns,
            change,
            route_reads_rows,
            &mut self.stats,
        ) {
            Ok(shaped) => shaped,
            Err(err) => return Verdict::Failed(err),
        };
        // The change as read: kept only when a later expression reads a row the rule reshaped.
        // Otherwise the output itself shows those expressions what they read.
        let as_read = shaped.as_read;
        let mut outputs = match shaped.rule {
            None => Outputs::One(shaped.change),
            Some(matched) => {
                let finished = matched.rule.finish(as_read.as_ref(), shaped.change);
                let produced = match &finished {
                    Ok(Ok(outputs)) => outputs.len(),
                    _ => 0,
                };
                self.stats[matched.index].record(matched.started, produced);
                match finished {
                    Ok(Ok(outputs)) => outputs,
                    Ok(Err(reason)) => return Verdict::Filtered(reason),
                    Err(err) => return Verdict::Failed(err),
                }
            }
        };
        if let Some(route) = shared {
            for out in outputs.as_mut_slice() {
                out.route = Some(Arc::clone(&route));
            }
        } else if let Some(cel) = per_output {
            for out in outputs.as_mut_slice() {
                let read = as_read.as_ref().unwrap_or(out);
                match cel.route(read, out) {
                    Ok(Some(route)) => out.route = Some(Arc::new(route)),
                    Ok(None) => {}
                    Err(err) => return Verdict::Failed(err),
                }
            }
        }
        Verdict::Deliver(outputs)
    }

    /// Per column rule that ran since the last take: its label (`name`, else `columns[<i>]`),
    /// the time spent in its step (compute, shaping, projection, `drop_if`, `explode`), and the
    /// outputs it produced. Resets them. Allocates nothing when no rule ran.
    ///
    /// The time is `None` for a rule with only include, exclude and rename: its step is not
    /// timed, and reads no clock (R14).
    pub fn take_rule_stats(&mut self) -> Vec<(Arc<str>, Option<Duration>, u64)> {
        self.stats
            .iter_mut()
            .zip(&self.transform.columns)
            .filter(|(stats, _)| stats.runs > 0)
            .map(|(stats, rule)| {
                let stats = std::mem::take(stats);
                (
                    Arc::clone(&rule.label),
                    rule.timed.then_some(stats.elapsed),
                    stats.outputs,
                )
            })
            .collect()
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
            stats: vec![columns::RuleStats::default(); self.columns.len()],
        }
    }

    /// Whether a route expression reads anything but `source`, `schema`, `table` and `key`, or
    /// reads `out`: such routes can differ between the changes of one key (R8).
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
            output_index: 0,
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
    fn outputs_are_indexed_in_order() {
        let one = Outputs::indexed(vec![change("p", "a", Op::Insert)]);
        assert!(matches!(one, Outputs::One(_)));
        assert_eq!(one.len(), 1);
        assert!(!one.is_empty());
        let mut many = Outputs::indexed(vec![
            change("p", "a", Op::Insert),
            change("p", "b", Op::Insert),
            change("p", "c", Op::Insert),
        ]);
        assert_eq!(many.len(), 3);
        many.as_mut_slice()[1].op = Op::Update;
        assert_eq!(many.as_slice()[1].op, Op::Update);
        let iter = many.into_iter();
        assert_eq!(iter.len(), 3);
        let got: Vec<_> = iter.map(|c| (c.table, c.output_index)).collect();
        assert_eq!(got, [("a".into(), 0), ("b".into(), 1), ("c".into(), 2)]);
        let got: Vec<_> = one.into_iter().map(|c| c.output_index).collect();
        assert_eq!(got, [0]);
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
