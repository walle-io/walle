//! Per-pipeline filtering, projection and routing, applied by the worker before the sink.

mod cel;
mod columns;
mod config;
mod glob;
mod shape;

pub use config::{
    CastType, ColumnRule, CompileError, EnrichConfig, ExplodeSpec, HashSpec, MaskSpec,
    OnTransformError, Secret, TableSelection, TransformConfig,
};

use std::sync::Arc;
use std::time::Duration;

use glob::Glob;
use walle_core::{Change, Op, Route, RouteField};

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
    /// A Python function returned no outputs (plan 16c).
    Python,
}

impl FilterReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Op => "op",
            Self::Filter => "filter",
            Self::DropIf => "drop_if",
            Self::ExplodeEmpty => "explode_empty",
            Self::Python => "python",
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
    /// An enrichment: its `join_on`, or a `required` row that is missing.
    Enrich,
    /// A Python function (plan 16c): an exception, or an output walle cannot deliver.
    Python,
    /// The change's table schema could not be resolved (a dry run, plan 16d).
    Schema,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Filter => "filter",
            Self::Route => "route",
            Self::Columns => "columns",
            Self::Compute => "compute",
            Self::Enrich => "enrich",
            Self::Python => "python",
            Self::Schema => "schema",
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
    /// `changes` with `output_index` set to each one's position, `One` when there is exactly
    /// one; `None` for none.
    pub fn from_changes(changes: Vec<Change>) -> Option<Outputs> {
        (!changes.is_empty()).then(|| Self::indexed(changes))
    }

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

/// A change after the built-ins (T5 step 4), before its route (step 6): its outputs, which the
/// Python step may replace, and what [`Runner::route`] needs to route them.
#[derive(Debug)]
pub struct Built {
    pub outputs: Outputs,
    pub routing: Routing,
}

/// What routing a [`Built`] change needs from before its built-ins: the change as read (kept only
/// when a route expression reads a row the column rule reshaped) and the `out`-free route. The
/// default routes nothing.
#[derive(Debug, Default)]
pub struct Routing {
    as_read: Option<Change>,
    shared: Option<Arc<Route>>,
}

/// `route` with `set`'s fields over it.
fn overlay(route: &Route, set: &Route) -> Route {
    let mut merged = route.clone();
    merged
        .0
        .extend(set.0.iter().map(|(k, v)| (k.clone(), v.clone())));
    merged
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
    ///
    /// It is [`Self::select_and_filter`], then [`Self::finish`]; the worker runs enrichment
    /// between the two (T5).
    pub fn apply(&mut self, change: Change) -> Verdict {
        if let Some(verdict) = self.select_and_filter(&change) {
            return verdict;
        }
        self.finish(change)
    }

    /// Table and op selection, then the filter, on `change` as read. `Some`: the change is
    /// filtered out or failed; `None`: it goes on to enrichment and [`Self::finish`].
    pub fn select_and_filter(&mut self, change: &Change) -> Option<Verdict> {
        if let Err(reason) = self.transform.selects(change) {
            return Some(Verdict::Filtered(reason));
        }
        if let Some(cel) = &self.transform.cel {
            match cel.filter(change) {
                Ok(true) => {}
                Ok(false) => return Some(Verdict::Filtered(FilterReason::Filter)),
                Err(err) => return Some(Verdict::Failed(err)),
            }
        }
        None
    }

    /// The rest of [`Self::apply`] on a change [`Self::select_and_filter`] kept, enriched or
    /// not: the `out`-free route, the column rule (ending with `drop_if` and `explode`), then the
    /// `out` route. It is [`Self::builtins`], then [`Self::route`]; the worker runs the Python
    /// step between the two (T5 step 5).
    pub fn finish(&mut self, change: Change) -> Verdict {
        match self.builtins(change, false) {
            Ok(built) => self.route(built),
            Err(verdict) => verdict,
        }
    }

    /// The built-ins (T5 step 4) of a change [`Self::select_and_filter`] kept: the `out`-free
    /// route, evaluated on the change as read, then the column rule. `Err`: the change is
    /// filtered or failed. Nothing is cloned that [`Self::finish`] did not clone before, unless
    /// `keep_as_read`: then a route expression that reads a row (`key`, `before`, `after`,
    /// `changed`) always gets the change as read, even when no column rule reshaped it. The
    /// worker sets it when a Python step runs between this and [`Self::route`], since the outputs
    /// that reach the route are then the functions', not the change as read.
    // The `Err` is `Filtered` or `Failed`, both small; boxing it would allocate per filtered
    // change.
    #[allow(clippy::result_large_err)]
    pub fn builtins(&mut self, change: Change, keep_as_read: bool) -> Result<Built, Verdict> {
        let cel = self.transform.cel.as_ref();
        let route = cel.filter(|c| c.has_route());
        let per_output = route.filter(|c| c.route_reads_out());
        // An `out`-free route reads only the change as read: evaluated here, it needs no copy.
        let shared = match route.filter(|_| per_output.is_none()) {
            Some(cel) => match cel.route(&change, &change) {
                Ok(route) => route.map(Arc::new),
                Err(err) => return Err(Verdict::Failed(err)),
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
            Err(err) => return Err(Verdict::Failed(err)),
        };
        // The change as read: kept only when a later expression reads a row the rule reshaped,
        // or (`keep_as_read`) one the Python step may rewrite. Otherwise the output itself shows
        // those expressions what they read. A matched rule already kept it for a route that
        // reads rows; unmatched, the change is still as read, so this is its only copy.
        let as_read = match shaped.as_read {
            None if keep_as_read && route_reads_rows => Some(shaped.change.clone()),
            as_read => as_read,
        };
        let outputs = match shaped.rule {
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
                    Ok(Err(reason)) => return Err(Verdict::Filtered(reason)),
                    Err(err) => return Err(Verdict::Failed(err)),
                }
            }
        };
        Ok(Built {
            outputs,
            routing: Routing { as_read, shared },
        })
    }

    /// The `route` of each of `built`'s outputs (T5 step 6): the shared `out`-free route, or the
    /// route expressions evaluated per output. An output that arrives with a route of its own
    /// (set by a Python function) keeps its fields over the expressions' (T5: an explicit `Out`
    /// value wins).
    pub fn route(&mut self, built: Built) -> Verdict {
        let Built {
            mut outputs,
            routing: Routing { as_read, shared },
        } = built;
        let per_output = self
            .transform
            .cel
            .as_ref()
            .filter(|c| c.has_route() && c.route_reads_out());
        if let Some(route) = shared {
            for out in outputs.as_mut_slice() {
                out.route = Some(match out.route.take() {
                    None => Arc::clone(&route),
                    Some(set) => Arc::new(overlay(&route, &set)),
                });
            }
        } else if let Some(cel) = per_output {
            for out in outputs.as_mut_slice() {
                let read = as_read.as_ref().unwrap_or(out);
                match cel.route(read, out) {
                    Ok(route) => {
                        out.route = match (route, out.route.take()) {
                            (route, None) => route.map(Arc::new),
                            (None, set) => set,
                            (Some(route), Some(set)) => Some(Arc::new(overlay(&route, &set))),
                        }
                    }
                    Err(err) => return Verdict::Failed(err),
                }
            }
        }
        Verdict::Deliver(outputs)
    }

    /// The canonical text of the join value of enrichment `i` (an index into
    /// [`Transform::enrichments`]) for `change` as read; `None` when it is null or absent (no
    /// lookup, `null` in `enriched`). A missing key is null too, and WARNs at most once a minute
    /// per enrichment, naming it and the key. Any other type, or another evaluation error, fails
    /// the change (stage `enrich`).
    pub fn join_value(&self, i: usize, change: &Change) -> Result<Option<String>, TransformError> {
        let enrichment = &self.transform.enrich[i];
        match enrichment.join_on.join_value(change) {
            Ok(cel::Join::Value(text)) => Ok(text),
            Ok(cel::Join::Missing(key)) => {
                let mut last = enrichment
                    .missing_warned
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if last.is_none_or(|t| t.elapsed() >= MISSING_KEY_WARNING_INTERVAL) {
                    *last = Some(std::time::Instant::now());
                    tracing::warn!(
                        enrichment = %enrichment.name,
                        key = %key,
                        "join_on names a column the change does not have (a typo, or a column missing from this row); joining null"
                    );
                }
                Ok(None)
            }
            Err(message) => Err(TransformError {
                stage: Stage::Enrich,
                message,
            }),
        }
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

/// A compiled enrichment of a pipeline: its name, the tables whose changes it enriches and its
/// `join_on`. The query lives with the [`walle_core::Enricher`].
#[derive(Debug)]
pub struct Enrichment {
    name: String,
    tables: Vec<Glob>,
    join_on: cel::JoinExpr,
    required: bool,
    /// When a `join_on` last selected a missing key and was warned about (shared by every
    /// partition of the pipeline).
    missing_warned: std::sync::Mutex<Option<std::time::Instant>>,
}

/// A `join_on` selecting a missing key is warned about at most this often per enrichment.
const MISSING_KEY_WARNING_INTERVAL: Duration = Duration::from_secs(60);

impl Enrichment {
    /// The key of its row in `enriched`, and its name in the enricher.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether a change of `namespace.table` is enriched by it.
    pub fn matches(&self, namespace: &str, table: &str) -> bool {
        self.tables.iter().any(|g| g.matches(namespace, table))
    }

    /// Whether a join value without a row fails the change.
    pub fn required(&self) -> bool {
        self.required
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
    enrich: Vec<Enrichment>,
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

/// CEL words an enrichment name cannot be: `enriched.<name>` would not parse.
const CEL_RESERVED: [&str; 4] = ["true", "false", "null", "in"];

/// Checks the static fields of `enrich` and compiles each `join_on`.
fn compile_enrich(enrich: &[EnrichConfig]) -> Result<Vec<Enrichment>, CompileError> {
    let mut seen = std::collections::HashSet::new();
    let mut env: Option<Arc<::cel::Env>> = None;
    let mut compiled = Vec::with_capacity(enrich.len());
    for (i, e) in enrich.iter().enumerate() {
        let err = |field: &str, message: String| CompileError {
            field: format!("enrich[{i}].{field}"),
            message,
        };
        let mut chars = e.name.chars();
        let ident = chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !ident {
            return Err(err(
                "name",
                format!(
                    "{:?} is not an identifier: use letters, digits and underscores, not starting with a digit",
                    e.name
                ),
            ));
        }
        if CEL_RESERVED.contains(&e.name.as_str()) {
            return Err(err(
                "name",
                format!("{:?} is a reserved word in CEL", e.name),
            ));
        }
        if !seen.insert(e.name.as_str()) {
            return Err(err(
                "name",
                format!("duplicate enrichment name {:?}", e.name),
            ));
        }
        if e.tables.is_empty() {
            return Err(err("tables", "must list at least one table glob".into()));
        }
        let tables = compile_globs(&e.tables, &format!("enrich[{i}].tables"))?;
        // Not quoted: `query` and `join_on` can hold an interpolated secret.
        for (field, value) in [
            ("query", &e.query),
            ("key", &e.key),
            ("join_on", &e.join_on),
        ] {
            if value.trim().is_empty() {
                return Err(err(field, "must not be empty".into()));
            }
        }
        if !(EnrichConfig::MIN_TIMEOUT..=EnrichConfig::MAX_TIMEOUT).contains(&e.timeout) {
            return Err(err("timeout", "must be between 1ms and 60s".into()));
        }
        if !(1..=EnrichConfig::MAX_CONNECTIONS).contains(&e.max_connections) {
            return Err(err("max_connections", "must be between 1 and 64".into()));
        }
        let env = env.get_or_insert_with(|| Arc::new(cel::env()));
        let join_on = cel::Cel::compile_join(env, &format!("enrich[{i}].join_on"), &e.join_on)?;
        compiled.push(Enrichment {
            name: e.name.clone(),
            tables,
            join_on,
            required: e.required,
            missing_warned: std::sync::Mutex::new(None),
        });
    }
    Ok(compiled)
}

impl Transform {
    pub fn identity() -> Transform {
        Transform {
            include: None,
            exclude: Vec::new(),
            ops: None,
            columns: Vec::new(),
            cel: None,
            enrich: Vec::new(),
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
        let enrich = compile_enrich(&config.enrich)?;
        Ok(Transform {
            include,
            exclude,
            ops: config.ops.clone(),
            columns,
            cel,
            enrich,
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
            && self.enrich.is_empty()
    }

    /// The pipeline's enrichments, in config order; [`Runner::join_value`] takes an index into
    /// it.
    pub fn enrichments(&self) -> &[Enrichment] {
        &self.enrich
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

    /// The schema a change of `schema` has after the pipeline's `columns` rules: the first rule
    /// matching its table projects it exactly as it projects the change's row at runtime (kept,
    /// renamed, cast, masked and hashed columns, then computed, set and exploded ones), keeping
    /// the version. `schema` itself when no rule matches. `Err` when the matching rule cannot be
    /// applied to it (a change of it fails at stage `columns`).
    pub fn project_schema(
        &self,
        schema: &Arc<walle_core::schema::TableSchema>,
    ) -> Result<Arc<walle_core::schema::TableSchema>, String> {
        columns::project_schema(&self.columns, schema)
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
            replay: None,
            output_index: 0,
            enriched: None,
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

    fn enrich(name: &str) -> EnrichConfig {
        EnrichConfig {
            name: name.into(),
            tables: vec!["public.orders".into()],
            query: "SELECT id FROM customers WHERE id = ANY($1::int8[])".into(),
            key: "id".into(),
            join_on: "after.customer_id".into(),
            required: false,
            dsn: None,
            timeout: EnrichConfig::default_timeout(),
            max_connections: EnrichConfig::default_max_connections(),
        }
    }

    fn enrich_err(mut e: EnrichConfig, edit: impl Fn(&mut EnrichConfig)) -> CompileError {
        edit(&mut e);
        let config = TransformConfig {
            enrich: vec![e],
            ..Default::default()
        };
        Transform::compile(&config, &[]).expect_err("compile error")
    }

    #[test]
    fn enrich_config_defaults_and_limits() {
        let parsed: EnrichConfig = serde_json::from_value(serde_json::json!({
            "name": "customer", "tables": ["public.orders"], "query": "q", "key": "id",
            "join_on": "after.customer_id"
        }))
        .unwrap();
        assert_eq!(parsed.timeout, Duration::from_secs(5));
        assert_eq!(parsed.max_connections, 4);
        assert!(!parsed.required);
        assert!(parsed.dsn.is_none());
        let timeout: EnrichConfig = serde_json::from_value(serde_json::json!({
            "name": "c", "tables": ["a.b"], "query": "q", "key": "id", "join_on": "x",
            "timeout": "250ms", "dsn": "postgres://u:tok-dsn@h/db"
        }))
        .unwrap();
        assert_eq!(timeout.timeout, Duration::from_millis(250));
        assert!(!format!("{timeout:?}").contains("tok-dsn"));

        let ok = TransformConfig {
            enrich: vec![enrich("customer"), enrich("plan_2")],
            ..Default::default()
        };
        Transform::compile(&ok, &[]).unwrap();

        let e = enrich_err(enrich("c"), |e| e.timeout = Duration::ZERO);
        assert_eq!(e.field, "enrich[0].timeout");
        let e = enrich_err(enrich("c"), |e| e.timeout = Duration::from_secs(61));
        assert_eq!(e.field, "enrich[0].timeout");
        let e = enrich_err(enrich("c"), |e| e.max_connections = 0);
        assert_eq!(e.field, "enrich[0].max_connections");
        let e = enrich_err(enrich("c"), |e| e.max_connections = 65);
        assert_eq!(e.field, "enrich[0].max_connections");
        let e = enrich_err(enrich("c"), |e| e.tables.clear());
        assert_eq!(e.field, "enrich[0].tables");
        let e = enrich_err(enrich("c"), |e| e.tables = vec!["orders".into()]);
        assert_eq!(e.field, "enrich[0].tables[0]");
        for bad in ["", "1a", "a-b", "a b"] {
            let e = enrich_err(enrich("c"), |e| e.name = bad.into());
            assert_eq!(e.field, "enrich[0].name", "{bad}");
        }
        for reserved in ["true", "false", "null", "in"] {
            let e = enrich_err(enrich("c"), |e| e.name = reserved.into());
            assert_eq!(e.field, "enrich[0].name", "{reserved}");
            assert_eq!(e.message, format!("{reserved:?} is a reserved word in CEL"));
        }
        let e = enrich_err(enrich("c"), |e| e.query = " ".into());
        assert_eq!(
            (e.field.as_str(), e.message.as_str()),
            ("enrich[0].query", "must not be empty")
        );
        let e = enrich_err(enrich("c"), |e| e.key.clear());
        assert_eq!(
            (e.field.as_str(), e.message.as_str()),
            ("enrich[0].key", "must not be empty")
        );
        let e = enrich_err(enrich("c"), |e| e.join_on.clear());
        assert_eq!(
            (e.field.as_str(), e.message.as_str()),
            ("enrich[0].join_on", "must not be empty")
        );

        let dup = TransformConfig {
            enrich: vec![enrich("customer"), enrich("customer")],
            ..Default::default()
        };
        let e = Transform::compile(&dup, &[]).expect_err("duplicate");
        assert_eq!(e.field, "enrich[1].name");
        assert!(e.message.contains("duplicate enrichment name"), "{e}");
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

    /// `finish` is `builtins` then `route`; a route field an output arrives with (set by a
    /// Python function) wins over the route expressions, shared or per output.
    #[test]
    fn route_keeps_fields_an_output_set() {
        use walle_core::{RouteKind, RouteValue};
        let fields = [
            RouteField {
                name: "topic",
                kind: RouteKind::Text,
            },
            RouteField {
                name: "key",
                kind: RouteKind::Text,
            },
        ];
        let text = |v: &str| RouteValue::Text(v.into());
        for expression in ["'shared'", "out.table"] {
            let cfg = TransformConfig {
                route: [("topic".to_string(), expression.to_string())].into(),
                ..Default::default()
            };
            let transform = Arc::new(Transform::compile(&cfg, &fields).unwrap());
            let mut runner = transform.runner();
            let expected = if expression == "out.table" {
                "a"
            } else {
                "shared"
            };

            let Verdict::Deliver(outputs) = runner.finish(change("p", "a", Op::Insert)) else {
                panic!("delivered");
            };
            let route = outputs.as_slice()[0].route.as_deref().unwrap();
            assert_eq!(route.text("topic"), Some(expected));

            let mut built = runner
                .builtins(change("p", "a", Op::Insert), false)
                .unwrap();
            let set = [
                ("key".to_owned(), text("k")),
                ("topic".to_owned(), text("mine")),
            ];
            built.outputs.as_mut_slice()[0].route = Some(Arc::new(Route(set.into())));
            let Verdict::Deliver(outputs) = runner.route(built) else {
                panic!("delivered");
            };
            let route = outputs.as_slice()[0].route.as_deref().unwrap();
            assert_eq!(route.text("topic"), Some("mine"), "{expression}");
            assert_eq!(route.text("key"), Some("k"), "{expression}");

            let mut built = runner
                .builtins(change("p", "a", Op::Insert), false)
                .unwrap();
            let set = [("key".to_owned(), text("k"))];
            built.outputs.as_mut_slice()[0].route = Some(Arc::new(Route(set.into())));
            let Verdict::Deliver(outputs) = runner.route(built) else {
                panic!("delivered");
            };
            let route = outputs.as_slice()[0].route.as_deref().unwrap();
            assert_eq!(route.text("topic"), Some(expected), "{expression}");
            assert_eq!(route.text("key"), Some("k"), "{expression}");
        }
        assert!(Outputs::from_changes(Vec::new()).is_none());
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
