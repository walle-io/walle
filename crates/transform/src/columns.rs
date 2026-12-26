//! Column rules: `compute`, `cast`, `mask`, `hash` and `set`, then include, exclude and rename,
//! shaping only what the sink receives.
//!
//! Inside one rule: computed columns are evaluated first, on the change as read (R2); then cast,
//! mask and hash run on source-named columns of `key`, `before` and `after`; then the projection
//! (include, exclude, rename) of the source columns; the computed and static columns are appended
//! to `after` last, so no projection can drop them (T7). Then `drop_if` and `explode` run on the
//! shaped change ([`Rule::finish`]), reading it as `out` and the change as read as the variables.
//!
//! Rules match source column names exactly (case-sensitive). Key columns are never removed (R3).
//! A change whose schema is unknown cannot be projected safely and fails (R7).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use walle_core::schema::{Column, TableSchema};
use walle_core::{Change, Op, Row, Value};

use crate::cel::{self, ValueExpr};
use crate::config::{CastType, ColumnRule, MaskSpec};
use crate::glob::Glob;
use crate::shape::{self, Hasher};
use crate::{
    CompileError, FilterReason, Outputs, Stage, TransformError, compile_globs, matches_nothing,
};

/// The smallest HMAC key `hash` accepts.
const MIN_KEY_BYTES: usize = 16;

/// What one shaped column becomes.
#[derive(Debug, Clone)]
enum Shape {
    Cast(CastType),
    Mask(MaskSpec),
    Hash(Arc<Hasher>),
}

impl Shape {
    /// The type name of the column's values afterwards, for the derived schema.
    fn type_name(&self) -> &'static str {
        match self {
            Self::Cast(CastType::Text) | Self::Mask(_) | Self::Hash(_) => "text",
            Self::Cast(CastType::Int) => "int8",
            Self::Cast(CastType::Float) => "float8",
            Self::Cast(CastType::Decimal) => "numeric",
            Self::Cast(CastType::Bool) => "bool",
            Self::Cast(CastType::Json) => "jsonb",
        }
    }
}

/// A compiled column rule.
pub(crate) struct Rule {
    /// The rule's metric label: its `name`, else `columns[<i>]`.
    pub(crate) label: Arc<str>,
    tables: Vec<Glob>,
    include: Option<Vec<String>>,
    exclude: Vec<String>,
    rename: BTreeMap<String, String>,
    /// Computed columns, in name order.
    compute: Vec<(String, ValueExpr)>,
    /// Source column name to what it becomes.
    shapes: BTreeMap<String, Shape>,
    /// Static columns, in name order.
    set: Vec<(String, Value)>,
    drop_if: Option<ValueExpr>,
    /// The column each element goes in, and the list expression.
    explode: Option<(String, ValueExpr)>,
    /// Whether the rule has a step beyond include, exclude and rename: only such a rule's step
    /// is timed (R14).
    pub(crate) timed: bool,
}

/// Names only: a static value can come from the environment.
impl std::fmt::Debug for Rule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rule")
            .field("label", &self.label)
            .field("tables", &self.tables)
            .field("include", &self.include)
            .field("exclude", &self.exclude)
            .field("rename", &self.rename)
            .field("compute", &names_of(&self.compute))
            .field("shapes", &self.shapes)
            .field("set", &names_of(&self.set))
            .field("drop_if", &self.drop_if)
            .field("explode", &self.explode)
            .finish()
    }
}

fn names_of<T>(v: &[(String, T)]) -> Vec<&str> {
    v.iter().map(|(n, _)| n.as_str()).collect()
}

/// A `set` value as a column value; `None` when it is not a scalar.
fn scalar(value: &serde_json::Value) -> Result<Value, &'static str> {
    use serde_json::Value as J;
    Ok(match value {
        J::Null => Value::Null,
        J::Bool(b) => Value::Bool(*b),
        J::String(s) => Value::Text(s.clone()),
        J::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => Value::Int(i),
            _ if n.is_u64() => return Err("integer does not fit in 64 bits"),
            (None, Some(f)) => Value::Float(f),
            (None, None) => return Err("number is not representable"),
        },
        J::Array(_) | J::Object(_) => return Err("set values must be scalars"),
    })
}

pub(crate) fn compile(rules: &[ColumnRule]) -> Result<Vec<Rule>, CompileError> {
    let mut env: Option<Arc<::cel::Env>> = None;
    rules
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let at = |suffix: &str, message: String| CompileError {
                field: format!("columns[{i}]{suffix}"),
                message,
            };
            if r.tables.is_empty() {
                return Err(matches_nothing(&format!("columns[{i}].tables")));
            }
            let tables = compile_globs(&r.tables, &format!("columns[{i}].tables"))?;
            if r.include.is_some() && !r.exclude.is_empty() {
                return Err(at("", "set either include or exclude, not both".to_owned()));
            }
            if r.include.as_deref().is_some_and(<[_]>::is_empty) {
                return Err(matches_nothing(&format!("columns[{i}].include")));
            }
            let mut targets = HashSet::new();
            for target in r.rename.values() {
                if !targets.insert(target.as_str()) {
                    return Err(at(
                        ".rename",
                        format!("two columns are renamed to {target:?}"),
                    ));
                }
            }

            // A column is shaped by one of cast, mask and hash.
            let mut shapes: BTreeMap<String, Shape> = BTreeMap::new();
            let mut shaped_by: BTreeMap<&str, &str> = BTreeMap::new();
            let twice = |name: &str, first: &str, path: String| {
                at(
                    &path,
                    format!("column {name:?} is shaped twice (also by {first})"),
                )
            };
            for (name, to) in &r.cast {
                if let Some(first) = shaped_by.insert(name, "cast") {
                    return Err(twice(name, first, format!(".cast.{name}")));
                }
                shapes.insert(name.clone(), Shape::Cast(*to));
            }
            for (name, spec) in &r.mask {
                if let Some(first) = shaped_by.insert(name, "mask") {
                    return Err(twice(name, first, format!(".mask.{name}")));
                }
                shapes.insert(name.clone(), Shape::Mask(*spec));
            }
            if let Some(hash) = &r.hash {
                if hash.columns.is_empty() {
                    return Err(matches_nothing(&format!("columns[{i}].hash.columns")));
                }
                if hash.key.expose().len() < MIN_KEY_BYTES {
                    return Err(at(
                        ".hash.key",
                        format!("hash.key must be at least {MIN_KEY_BYTES} bytes"),
                    ));
                }
                let hasher = Arc::new(Hasher::new(hash.key.expose().as_bytes()));
                for (j, name) in hash.columns.iter().enumerate() {
                    if let Some(first) = shaped_by.insert(name, "hash") {
                        return Err(twice(name, first, format!(".hash.columns[{j}]")));
                    }
                    shapes.insert(name.clone(), Shape::Hash(Arc::clone(&hasher)));
                }
            }

            let mut compute = Vec::with_capacity(r.compute.len());
            for (name, src) in &r.compute {
                let env = env.get_or_insert_with(|| Arc::new(cel::env()));
                let expr = cel::Cel::compile_value(
                    env,
                    &format!("columns[{i}].compute.{name}"),
                    src,
                    false,
                )?;
                compute.push((name.clone(), expr));
            }
            let mut set = Vec::with_capacity(r.set.len());
            for (name, value) in &r.set {
                let value = scalar(value).map_err(|m| at(&format!(".set.{name}"), m.to_owned()))?;
                if r.compute.contains_key(name) {
                    return Err(at(
                        &format!(".set.{name}"),
                        format!("{name:?} is already a column: computed by compute.{name}"),
                    ));
                }
                set.push((name.clone(), value));
            }
            for (from, to) in &r.rename {
                if r.compute.contains_key(to) || r.set.contains_key(to) {
                    return Err(at(
                        &format!(".rename.{from}"),
                        format!("{to:?} is already a column: a computed or static one"),
                    ));
                }
            }
            let drop_if = r
                .drop_if
                .as_deref()
                .map(|src| {
                    let env = env.get_or_insert_with(|| Arc::new(cel::env()));
                    cel::Cel::compile_value(env, &format!("columns[{i}].drop_if"), src, true)
                })
                .transpose()?;
            let explode = match &r.explode {
                None => None,
                Some(spec) => {
                    let name = &spec.r#as;
                    if name.is_empty() {
                        return Err(at(".explode.as", "names no column".to_owned()));
                    }
                    if r.compute.contains_key(name)
                        || r.set.contains_key(name)
                        || r.rename.values().any(|to| to == name)
                    {
                        return Err(at(
                            ".explode.as",
                            format!(
                                "{name:?} is already a column: a computed, static or renamed one"
                            ),
                        ));
                    }
                    let env = env.get_or_insert_with(|| Arc::new(cel::env()));
                    let expr = cel::Cel::compile_value(
                        env,
                        &format!("columns[{i}].explode.expr"),
                        &spec.expr,
                        true,
                    )?;
                    Some((name.clone(), expr))
                }
            };
            let timed = !compute.is_empty()
                || !shapes.is_empty()
                || !set.is_empty()
                || drop_if.is_some()
                || explode.is_some();
            Ok(Rule {
                timed,
                label: r
                    .name
                    .as_deref()
                    .map_or_else(|| format!("columns[{i}]").into(), Arc::from),
                tables,
                include: r.include.clone(),
                exclude: r.exclude.clone(),
                rename: r.rename.clone(),
                compute,
                shapes,
                set,
                drop_if,
                explode,
            })
        })
        .collect()
}

/// How one (table, schema version) is projected.
enum Entry {
    /// No rule matches the table.
    Pass,
    Project(Projection),
    /// A rule matches but cannot be applied to this schema.
    Fail(String),
}

/// A shaped source column.
#[derive(Clone)]
struct Shaped {
    name: String,
    shape: Shape,
}

struct Projection {
    /// Index of the rule that matched.
    rule: usize,
    /// Source indexes of the kept columns, in order.
    keep: Vec<usize>,
    /// Source index -> projected index, for the kept ones.
    new_index: Vec<Option<u16>>,
    /// What shapes each source column; `None` when no column is shaped.
    shaped: Option<ShapedColumns>,
    schema: Arc<TableSchema>,
}

struct ShapedColumns {
    /// By source column index.
    row: Vec<Option<Shaped>>,
    /// By position in `key` (key columns in key order).
    key: Vec<Option<Shaped>>,
}

impl Rule {
    /// Whether `drop_if` or `explode` reads a row of the change as read, which the rule
    /// reshapes.
    fn reads_rows(&self) -> bool {
        self.drop_if.iter().any(ValueExpr::reads_rows)
            || self.explode.iter().any(|(_, e)| e.reads_rows())
    }

    /// `drop_if`, then `explode`, on `out`, the change this rule shaped; `as_read` is the change
    /// as read, or `None` when no expression reads a row the rule reshaped (`out` then stands in
    /// for it). `Err(reason)` filters the change.
    pub(crate) fn finish(
        &self,
        as_read: Option<&Change>,
        mut out: Change,
    ) -> Result<Result<Outputs, FilterReason>, TransformError> {
        let compute = |message| TransformError {
            stage: Stage::Compute,
            message,
        };
        if let Some(drop_if) = &self.drop_if
            && drop_if
                .drop_if(as_read.unwrap_or(&out), &out)
                .map_err(compute)?
        {
            return Ok(Err(FilterReason::DropIf));
        }
        let Some((_, explode)) = &self.explode else {
            return Ok(Ok(Outputs::One(out)));
        };
        // A change without an `after` has nowhere to put an element: not fanned out.
        if out.after.is_none() {
            return Ok(Ok(Outputs::One(out)));
        }
        let mut items = explode
            .explode(as_read.unwrap_or(&out), &out)
            .map_err(compute)?;
        let Some(last) = items.pop() else {
            return Ok(Err(FilterReason::ExplodeEmpty));
        };
        let mut outputs = Vec::with_capacity(items.len() + 1);
        for item in items {
            let mut output = out.clone();
            output.after.as_mut().expect("checked above").0.push(item);
            outputs.push(output);
        }
        out.after.as_mut().expect("checked above").0.push(last);
        outputs.push(out);
        Ok(Ok(Outputs::indexed(outputs)))
    }
}

#[cfg(test)]
thread_local! {
    /// How many times [`Cache::apply`] cloned a change as read on this thread.
    static AS_READ_CLONES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many rule steps [`Cache::apply`] timed (read the clock for) on this thread.
    static RULE_TIMERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many rule steps [`Cache::apply`] has timed on this thread: tests assert a change no rule
/// matches, or one a projection-only rule matches, reads no clock.
#[cfg(test)]
pub(crate) fn rule_timers() -> usize {
    RULE_TIMERS.with(std::cell::Cell::get)
}

/// How many changes as read [`Cache::apply`] has cloned on this thread: tests assert the hot
/// path makes none.
#[cfg(test)]
pub(crate) fn as_read_clones() -> usize {
    AS_READ_CLONES.with(std::cell::Cell::get)
}

/// What one rule did since the last take: how often it ran, the time spent in its step (only a
/// timed rule's), and the outputs it produced.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct RuleStats {
    pub(crate) runs: u64,
    pub(crate) elapsed: Duration,
    pub(crate) outputs: u64,
}

impl RuleStats {
    /// One run of the rule, started at `started` (`None` for an untimed rule: no clock is read),
    /// that produced `outputs`.
    pub(crate) fn record(&mut self, started: Option<Instant>, outputs: usize) {
        self.runs += 1;
        if let Some(started) = started {
            self.elapsed += started.elapsed();
        }
        self.outputs += outputs as u64;
    }
}

/// The rule that shaped a change, and when its step started (`None` when the rule is untimed).
pub(crate) struct Matched<'r> {
    pub(crate) rule: &'r Rule,
    /// Its index in the pipeline's rules.
    pub(crate) index: usize,
    pub(crate) started: Option<Instant>,
}

/// What [`Cache::apply`] made of a change.
pub(crate) struct Applied<'r> {
    /// The change, shaped and projected by the rule.
    pub(crate) change: Change,
    /// The change as read, kept only when a rule shaped it and a later expression reads one of
    /// its rows.
    pub(crate) as_read: Option<Change>,
    /// The rule that shaped it; [`Rule::finish`] completes it.
    pub(crate) rule: Option<Matched<'r>>,
}

/// Projection cache keyed by namespace, table and schema version (nested so lookups borrow
/// `&str` and never allocate). WARNs fire when an entry is computed, so once per key.
#[derive(Default)]
pub(crate) struct Cache {
    entries: HashMap<String, HashMap<String, HashMap<u32, Entry>>>,
}

impl Cache {
    /// Shapes `change` by the first rule matching its table. `route_reads_rows`: whether a route
    /// evaluated after shaping (one reading `out`) reads a row of the change as read, so it must
    /// be kept when the rule reshapes it. A matched rule's step is timed from here; a failure
    /// in it is recorded in `stats` (by rule index), a success is left to the caller to finish.
    pub(crate) fn apply<'r>(
        &mut self,
        rules: &'r [Rule],
        change: Change,
        route_reads_rows: bool,
        stats: &mut [RuleStats],
    ) -> Result<Applied<'r>, TransformError> {
        let unshaped = |change| {
            Ok(Applied {
                change,
                as_read: None,
                rule: None,
            })
        };
        if rules.is_empty() || change.op == Op::Message {
            return unshaped(change);
        }
        let known = change
            .schema
            .as_ref()
            .filter(|_| change.schema_version != 0)
            .cloned();
        let Some(schema) = known else {
            let (ns, table) = (change.namespace.as_str(), change.table.as_str());
            return if find_rule(rules, ns, table).is_some() {
                Err(fail(format!(
                    "schema of {ns}.{table} (version {}) is unknown, cannot apply column rules",
                    change.schema_version
                )))
            } else {
                unshaped(change)
            };
        };
        let entry = self.entry(rules, &change, &schema);
        match entry {
            Entry::Pass => unshaped(change),
            Entry::Fail(message) => Err(fail(message.clone())),
            Entry::Project(p) => {
                // Timed only here, inside a matched rule with a step beyond the projection (R14):
                // unmatched changes and projection-only rules read no clock.
                let rule = &rules[p.rule];
                let started = rule.timed.then(|| {
                    #[cfg(test)]
                    RULE_TIMERS.with(|n| n.set(n.get() + 1));
                    Instant::now()
                });
                match project(rule, p, change, route_reads_rows) {
                    Ok((change, as_read)) => Ok(Applied {
                        change,
                        as_read,
                        rule: Some(Matched {
                            rule,
                            index: p.rule,
                            started,
                        }),
                    }),
                    Err(err) => {
                        stats[p.rule].record(started, 0);
                        Err(err)
                    }
                }
            }
        }
    }

    fn entry(&mut self, rules: &[Rule], change: &Change, schema: &Arc<TableSchema>) -> &Entry {
        // Look up by &str first; allocate the keys only on a miss.
        if !self
            .entries
            .get(change.namespace.as_str())
            .is_some_and(|t| t.contains_key(change.table.as_str()))
        {
            self.entries
                .entry(change.namespace.clone())
                .or_default()
                .insert(change.table.clone(), HashMap::new());
        }
        let versions = self
            .entries
            .get_mut(change.namespace.as_str())
            .and_then(|t| t.get_mut(change.table.as_str()))
            .expect("inserted above");
        versions.entry(change.schema_version).or_insert_with(|| {
            match find_rule(rules, &change.namespace, &change.table) {
                None => Entry::Pass,
                Some((index, rule)) => match build(index, rule, schema, true) {
                    Ok(p) => Entry::Project(p),
                    Err(message) => Entry::Fail(message),
                },
            }
        })
    }
}

/// The schema of the first rule matching `schema`'s table, built as [`Cache::apply`] builds it
/// for a change (so the two cannot drift), without its WARNs; `schema` when none matches.
pub(crate) fn project_schema(
    rules: &[Rule],
    schema: &Arc<TableSchema>,
) -> Result<Arc<TableSchema>, String> {
    match find_rule(rules, &schema.namespace, &schema.table) {
        None => Ok(Arc::clone(schema)),
        Some((index, rule)) => build(index, rule, schema, false).map(|p| p.schema),
    }
}

/// `rule`'s compute, cast, mask, hash, set and projection (`p`) applied to `change`: the shaped
/// change, and the change as read when a later expression needs it.
fn project(
    rule: &Rule,
    p: &Projection,
    mut change: Change,
    route_reads_rows: bool,
) -> Result<(Change, Option<Change>), TransformError> {
    let as_read = (route_reads_rows || rule.reads_rows()).then(|| {
        #[cfg(test)]
        AS_READ_CLONES.with(|n| n.set(n.get() + 1));
        change.clone()
    });
    // Computed columns read the change as read, before anything is shaped (R2). A
    // change without an `after` has nowhere to put them.
    let computed = if change.after.is_some() && !rule.compute.is_empty() {
        cel::eval_values(&rule.compute, &change).map_err(|message| TransformError {
            stage: Stage::Compute,
            message,
        })?
    } else {
        Vec::new()
    };
    if let Some(shaped) = &p.shaped {
        shape_row(&mut change.key.0, &shaped.key)?;
        if let Some(row) = &mut change.before {
            shape_row(&mut row.0, &shaped.row)?;
        }
        if let Some(row) = &mut change.after {
            shape_row(&mut row.0, &shaped.row)?;
        }
    }
    project_row(&mut change.before, p);
    project_row(&mut change.after, p);
    if let Some(after) = &mut change.after {
        after.0.extend(computed);
        after.0.extend(rule.set.iter().map(|(_, v)| v.clone()));
    }
    change.changed_cols = change.changed_cols.take().map(|cols| {
        cols.into_iter()
            .filter_map(|c| p.new_index.get(usize::from(c)).copied().flatten())
            .collect()
    });
    change.schema = Some(Arc::clone(&p.schema));
    Ok((change, as_read))
}

fn fail(message: String) -> TransformError {
    TransformError {
        stage: Stage::Columns,
        message,
    }
}

fn find_rule<'a>(rules: &'a [Rule], ns: &str, table: &str) -> Option<(usize, &'a Rule)> {
    rules
        .iter()
        .enumerate()
        .find(|(_, r)| r.tables.iter().any(|g| g.matches(ns, table)))
}

/// Shapes `values` in place, `shapes` being aligned with them. A value that cannot be cast fails
/// the change; the message names the column and the two types, never the value.
fn shape_row(values: &mut [Value], shapes: &[Option<Shaped>]) -> Result<(), TransformError> {
    for (value, shaped) in values.iter_mut().zip(shapes) {
        let Some(Shaped { name, shape }) = shaped else {
            continue;
        };
        *value = match shape {
            Shape::Cast(to) => shape::cast(value, *to).ok_or_else(|| {
                fail(format!(
                    "cannot cast column {name} from {} to {}",
                    shape::type_name(value),
                    to.as_str()
                ))
            })?,
            Shape::Mask(spec) => {
                shape::mask(value, *spec).ok_or_else(|| no_text(name, "mask", value))?
            }
            Shape::Hash(hasher) => hasher
                .hash(value)
                .ok_or_else(|| no_text(name, "hash", value))?,
        };
    }
    Ok(())
}

fn no_text(name: &str, what: &str, value: &Value) -> TransformError {
    fail(format!(
        "cannot {what} column {name}: a {} value has no canonical text",
        shape::type_name(value)
    ))
}

fn project_row(row: &mut Option<Row>, p: &Projection) {
    if let Some(row) = row {
        let mut values: Vec<_> = row.0.drain(..).map(Some).collect();
        row.0 = p
            .keep
            .iter()
            .filter_map(|&i| values.get_mut(i).and_then(Option::take))
            .collect();
    }
}

/// The projection of `rule` (index `index`) for `schema`; with `warn`, the column names it
/// cannot find (and a cast key column) are logged as WARNs.
fn build(
    index: usize,
    rule: &Rule,
    schema: &Arc<TableSchema>,
    warn: bool,
) -> Result<Projection, String> {
    let logs = warn;
    let warn = |column: &str, message: &str| {
        if !logs {
            return;
        }
        tracing::warn!(
            namespace = %schema.namespace,
            table = %schema.table,
            schema_version = schema.version,
            column = %column,
            "{message}"
        );
    };
    let has = |name: &str| schema.columns.iter().any(|c| c.name == name);
    let named = rule
        .include
        .iter()
        .flatten()
        .chain(&rule.exclude)
        .chain(rule.rename.keys());
    for name in named {
        if !has(name) {
            warn(name, "column rule names a column the table does not have");
        }
    }
    // A typo'd mask or hash would deliver the real column, unmasked: fail. A cast only warns.
    for (name, shape) in &rule.shapes {
        if has(name) {
            continue;
        }
        let kind = match shape {
            Shape::Cast(_) => {
                warn(name, "column rule names a column the table does not have");
                continue;
            }
            Shape::Mask(_) => "mask",
            Shape::Hash(_) => "hash",
        };
        return Err(format!(
            "{kind} names column {name}, which {}.{} does not have",
            schema.namespace, schema.table
        ));
    }
    for (name, _) in rule
        .compute
        .iter()
        .map(|(n, _)| (n, ()))
        .chain(rule.set.iter().map(|(n, _)| (n, ())))
        .chain(rule.explode.iter().map(|(n, _)| (n, ())))
    {
        if has(name) {
            return Err(format!("{name} is already a column of the table"));
        }
    }

    // The key shapes the record key (`group_key()`, the Kafka record key): a mask merges distinct
    // keys, so it fails; a cast re-keys, so it warns (R13). A hash keeps keys distinct.
    for col in schema.columns.iter().filter(|c| c.key_ordinal.is_some()) {
        match rule.shapes.get(&col.name) {
            Some(Shape::Mask(_)) => {
                return Err(format!(
                    "mask on key column {} would merge distinct keys; use hash",
                    col.name
                ));
            }
            Some(Shape::Cast(_)) => warn(
                &col.name,
                &format!(
                    "cast on key column {} re-keys records: partitioning still follows the \
                     source key, so the order across source keys that share a new key is not \
                     guaranteed",
                    col.name
                ),
            ),
            Some(Shape::Hash(_)) | None => {}
        }
    }

    let mut keep = Vec::new();
    for (i, col) in schema.columns.iter().enumerate() {
        let is_key = col.key_ordinal.is_some();
        let wanted = match &rule.include {
            Some(include) => include.contains(&col.name),
            None => !rule.exclude.contains(&col.name),
        };
        if is_key && !wanted {
            // Only reachable by an explicit exclude; an include never needs to list the key.
            if rule.include.is_none() {
                warn(&col.name, "cannot exclude a key column, keeping it");
            }
        }
        if wanted || is_key {
            keep.push(i);
        }
    }

    let mut columns = Vec::with_capacity(keep.len() + rule.compute.len() + rule.set.len() + 1);
    let mut new_index = vec![None; schema.columns.len()];
    let mut seen = HashSet::new();
    for (new, &old) in keep.iter().enumerate() {
        let mut col = schema.columns[old].clone();
        if let Some(to) = rule.rename.get(&col.name) {
            col.name = to.clone();
        }
        if let Some(shape) = rule.shapes.get(&schema.columns[old].name) {
            col.type_name = shape.type_name().to_owned();
        }
        if !seen.insert(col.name.clone()) {
            return Err(format!("two columns named {}", col.name));
        }
        new_index[old] = Some(u16::try_from(new).map_err(|_| "too many columns".to_owned())?);
        columns.push(col);
    }
    let extra = |name: &str, type_name: String| Column {
        name: name.to_owned(),
        type_name,
        nullable: true,
        key_ordinal: None,
        source: serde_json::json!({}),
    };
    let appended = rule
        .compute
        .iter()
        .map(|(n, _)| extra(n, "computed".to_owned()))
        .chain(
            rule.set
                .iter()
                .map(|(n, v)| extra(n, shape::type_name(v).to_owned())),
        )
        .chain(
            rule.explode
                .iter()
                .map(|(n, _)| extra(n, "computed".to_owned())),
        );
    for col in appended {
        if !seen.insert(col.name.clone()) {
            return Err(format!("two columns named {}", col.name));
        }
        columns.push(col);
    }

    let shaped = if rule.shapes.is_empty() {
        None
    } else {
        let row: Vec<Option<Shaped>> = schema
            .columns
            .iter()
            .map(|c| {
                rule.shapes.get(&c.name).map(|shape| Shaped {
                    name: c.name.clone(),
                    shape: shape.clone(),
                })
            })
            .collect();
        let mut key_cols: Vec<(u16, usize)> = schema
            .columns
            .iter()
            .enumerate()
            .filter_map(|(i, c)| c.key_ordinal.map(|o| (o, i)))
            .collect();
        key_cols.sort_unstable();
        let key = key_cols.iter().map(|&(_, i)| row[i].clone()).collect();
        Some(ShapedColumns { row, key })
    };
    Ok(Projection {
        rule: index,
        keep,
        new_index,
        shaped,
        schema: Arc::new(TableSchema {
            columns,
            ..TableSchema::clone(schema)
        }),
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use serde_json::json;
    use walle_core::payload::ChangeV1;
    use walle_core::schema::{Column, TableSchema};
    use walle_core::{Op, Origin, Position, Row, SourceId, Value};
    use walle_testkit::logs::capture as logged;

    use super::*;
    use crate::{CastType, CompileError, MaskSpec, Stage, Transform, TransformConfig, Verdict};

    fn col(name: &str, key: Option<u16>) -> Column {
        Column {
            name: name.into(),
            type_name: "text".into(),
            nullable: true,
            key_ordinal: key,
            source: json!({}),
        }
    }

    fn schema(version: u32, cols: &[(&str, Option<u16>)]) -> Arc<TableSchema> {
        Arc::new(TableSchema {
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "users".into(),
            version,
            columns: cols.iter().map(|(n, k)| col(n, *k)).collect(),
            first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
            last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        })
    }

    fn row(vals: &[i64]) -> Row {
        Row(vals.iter().map(|v| Value::Int(*v)).collect())
    }

    /// users(id key, email, pw) at version 1, an update of row (1, 10, 100).
    fn users_change(schema: Option<Arc<TableSchema>>) -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "users".into(),
            op: Op::Update,
            key: row(&[1]),
            before: Some(row(&[1, 10, 100])),
            after: Some(row(&[1, 11, 101])),
            changed_cols: Some(vec![1, 2]),
            schema_version: schema.as_ref().map_or(0, |s| s.version),
            position: Position::from_bytes(Bytes::from_static(b"\x01")),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema,
            trace: None,
            route: None,
        }
    }

    fn users_schema() -> Arc<TableSchema> {
        schema(1, &[("id", Some(1)), ("email", None), ("pw", None)])
    }

    fn rule(tables: &[&str]) -> ColumnRule {
        ColumnRule {
            tables: tables.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    fn runner(rules: Vec<ColumnRule>) -> crate::Runner {
        let cfg = TransformConfig {
            columns: rules,
            ..Default::default()
        };
        Arc::new(Transform::compile(&cfg, &[]).unwrap()).runner()
    }

    fn delivered(v: Verdict) -> Change {
        match v {
            Verdict::Deliver(Outputs::One(c)) => c,
            other => panic!("expected Deliver, got {other:?}"),
        }
    }

    fn v1(c: &Change) -> serde_json::Value {
        serde_json::to_value(ChangeV1::new(c)).unwrap()
    }

    /// `Transform::project_schema` gives the schema a change of that schema has after the rule
    /// (the load-time types of Python functions are derived from it), keeping the version; a
    /// table no rule matches keeps its schema.
    #[test]
    fn project_schema_is_the_projected_change_schema() {
        let cfg = TransformConfig {
            columns: vec![ColumnRule {
                exclude: vec!["pw".into()],
                rename: [("email".to_owned(), "mail".to_owned())].into(),
                cast: [("id".to_owned(), CastType::Text)].into(),
                compute: [("doubled".to_owned(), "after.id * 2".to_owned())].into(),
                ..rule(&["public.users"])
            }],
            ..Default::default()
        };
        let transform = Arc::new(Transform::compile(&cfg, &[]).unwrap());
        let projected = transform.project_schema(&users_schema()).unwrap();
        let out = delivered(transform.runner().apply(users_change(Some(users_schema()))));
        assert_eq!(projected, *out.schema.as_ref().unwrap());
        assert_eq!(projected.version, 1);
        let names: Vec<&str> = projected.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "mail", "doubled"]);
        assert_eq!(projected.columns[0].type_name, "text");
        let other = Arc::new(TableSchema {
            table: "other".into(),
            ..TableSchema::clone(&users_schema())
        });
        assert!(Arc::ptr_eq(
            &transform.project_schema(&other).unwrap(),
            &other
        ));
    }

    #[test]
    fn exclude_drops_column_and_remaps_changed() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["public.users"])
        }]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        assert_eq!(out.before, Some(row(&[1, 10])));
        assert_eq!(out.after, Some(row(&[1, 11])));
        assert_eq!(out.changed_cols, Some(vec![1]));
        assert_eq!(out.key, row(&[1]));
        let j = v1(&out);
        assert!(!j.to_string().contains("pw"), "{j}");
        assert_eq!(j["changed"], json!(["email"]));
        assert_eq!(out.schema_version, 1);
    }

    #[test]
    fn include_keeps_listed_plus_key() {
        let mut r = runner(vec![ColumnRule {
            include: Some(vec!["email".into()]),
            ..rule(&["public.*"])
        }]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        let names: Vec<_> = out
            .schema
            .as_ref()
            .unwrap()
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, ["id", "email"]);
        assert_eq!(out.after, Some(row(&[1, 11])));
        assert_eq!(out.changed_cols, Some(vec![1]));
    }

    #[test]
    fn rename_applies_to_key_before_after() {
        let mut r = runner(vec![ColumnRule {
            rename: [("id".to_string(), "user_id".to_string())].into(),
            ..rule(&["public.users"])
        }]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        let j = v1(&out);
        assert_eq!(j["key"]["user_id"], json!({"t": "int", "v": 1}));
        assert!(j["before"]["user_id"].is_object(), "{j}");
        assert!(j["after"]["user_id"].is_object(), "{j}");
        assert!(j["key"].get("id").is_none() && j["after"].get("id").is_none());
        assert_eq!(out.schema.as_ref().unwrap().columns[0].key_ordinal, Some(1));
    }

    #[test]
    fn exclude_key_column_is_kept() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["id".into()],
            ..rule(&["public.users"])
        }]);
        let mut out = None;
        let log = logged(|| {
            out = Some(delivered(r.apply(users_change(Some(users_schema())))));
            // Same schema version again: nothing more is logged.
            let _ = r.apply(users_change(Some(users_schema())));
        });
        let out = out.unwrap();
        assert_eq!(out.after, Some(row(&[1, 11, 101])));
        assert_eq!(log.matches("WARN").count(), 1, "{log}");
        assert!(log.contains("column=id"), "{log}");
        assert!(log.contains("namespace=public"), "{log}");
        assert!(log.contains("table=users"), "{log}");
        assert!(log.contains("schema_version=1"), "{log}");
    }

    #[test]
    fn unknown_column_name_warns_once_and_delivers_unchanged() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pasword".into()],
            ..rule(&["public.users"])
        }]);
        let mut out = None;
        let log = logged(|| {
            out = Some(delivered(r.apply(users_change(Some(users_schema())))));
            let _ = r.apply(users_change(Some(users_schema())));
        });
        // Delivered unchanged: the typo excluded nothing, and nothing was silently dropped.
        assert_eq!(out.unwrap().after, Some(row(&[1, 11, 101])));
        assert_eq!(log.matches("WARN").count(), 1, "{log}");
        assert!(log.contains("pasword") && log.contains("users"), "{log}");
    }

    #[test]
    fn unknown_schema_with_matching_rule_fails() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["public.users"])
        }]);
        match r.apply(users_change(None)) {
            Verdict::Failed(e) => {
                assert_eq!(e.stage, Stage::Columns);
                assert!(e.message.contains("schema"), "{e}");
            }
            other => panic!("{other:?}"),
        }
        // A table no rule matches is unaffected.
        let mut other = users_change(None);
        other.table = "orders".into();
        assert!(matches!(r.apply(other), Verdict::Deliver(_)));
    }

    #[test]
    fn rename_collision_fails() {
        let mut r = runner(vec![ColumnRule {
            rename: [("email".to_string(), "id".to_string())].into(),
            ..rule(&["public.users"])
        }]);
        match r.apply(users_change(Some(users_schema()))) {
            Verdict::Failed(e) => {
                assert_eq!(e.stage, Stage::Columns);
                assert!(e.message.contains("two columns named id"), "{e}");
                assert_eq!(e.to_string(), format!("columns: {}", e.message));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn rename_swap_is_not_a_collision() {
        let mut r = runner(vec![ColumnRule {
            rename: [
                ("email".to_string(), "pw".to_string()),
                ("pw".to_string(), "email".to_string()),
            ]
            .into(),
            ..rule(&["public.users"])
        }]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        let names: Vec<_> = out
            .schema
            .as_ref()
            .unwrap()
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, ["id", "pw", "email"]);
    }

    fn compile_err(rules: Vec<ColumnRule>) -> CompileError {
        let cfg = TransformConfig {
            columns: rules,
            ..Default::default()
        };
        Transform::compile(&cfg, &[]).unwrap_err()
    }

    #[test]
    fn include_and_exclude_together_is_compile_error() {
        let err = compile_err(vec![
            rule(&["a.b"]),
            ColumnRule {
                include: Some(vec!["a".into()]),
                exclude: vec!["b".into()],
                ..rule(&["a.b"])
            },
        ]);
        assert_eq!(err.field, "columns[1]");
        assert!(err.message.contains("include") && err.message.contains("exclude"));
    }

    #[test]
    fn rename_targets_duplicate_is_compile_error() {
        let err = compile_err(vec![ColumnRule {
            rename: [
                ("a".to_string(), "x".to_string()),
                ("b".to_string(), "x".to_string()),
            ]
            .into(),
            ..rule(&["a.b"])
        }]);
        assert_eq!(err.field, "columns[0].rename");
        assert!(err.message.contains("x"), "{err}");
    }

    #[test]
    fn empty_tables_and_bad_globs_are_compile_errors() {
        let err = compile_err(vec![rule(&[])]);
        assert_eq!(err.field, "columns[0].tables");
        assert_eq!(err.message, "matches nothing; omit the field to select all");
        let err = compile_err(vec![rule(&["a.b", "users"])]);
        assert_eq!(err.field, "columns[0].tables[1]");
        let err = compile_err(vec![ColumnRule {
            include: Some(vec![]),
            ..rule(&["a.b"])
        }]);
        assert_eq!(err.field, "columns[0].include");
    }

    #[test]
    fn first_matching_rule_wins() {
        let mut r = runner(vec![
            ColumnRule {
                exclude: vec!["pw".into()],
                ..rule(&["public.users"])
            },
            ColumnRule {
                exclude: vec!["email".into()],
                ..rule(&["public.*"])
            },
        ]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        assert_eq!(out.after, Some(row(&[1, 11])));
        assert_eq!(out.changed_cols, Some(vec![1]));
    }

    #[test]
    fn no_matching_rule_leaves_change_unchanged() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["sales.*"])
        }]);
        let c = users_change(Some(users_schema()));
        assert_eq!(delivered(r.apply(c.clone())), c);
    }

    #[test]
    fn truncate_passes_through() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["public.users"])
        }]);
        let mut c = users_change(Some(users_schema()));
        c.op = Op::Truncate;
        c.key = Row(vec![]);
        c.before = None;
        c.after = None;
        c.changed_cols = None;
        let out = delivered(r.apply(c));
        assert_eq!(
            (out.before, out.after, out.changed_cols),
            (None, None, None)
        );
        assert_eq!(out.schema.unwrap().columns.len(), 2);
    }

    #[test]
    fn projection_cached_per_version() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["public.users"])
        }]);
        // Version 2 has the columns in another order: pw first.
        let v2 = schema(2, &[("pw", None), ("id", Some(1)), ("email", None)]);
        let a = delivered(r.apply(users_change(Some(users_schema()))));
        let mut c2 = users_change(Some(v2));
        c2.before = Some(row(&[100, 1, 10]));
        c2.after = Some(row(&[101, 1, 11]));
        c2.changed_cols = Some(vec![0, 2]);
        let b = delivered(r.apply(c2));
        assert_eq!(a.after, Some(row(&[1, 11])));
        assert_eq!(b.after, Some(row(&[1, 11])));
        assert_eq!(b.changed_cols, Some(vec![1]));
        assert_eq!(a.schema.unwrap().version, 1);
        assert_eq!(b.schema.unwrap().version, 2);
        // Back to version 1: cached entry still right.
        let again = delivered(r.apply(users_change(Some(users_schema()))));
        assert_eq!(again.after, Some(row(&[1, 11])));
    }

    #[test]
    fn selection_filters_before_projection() {
        let cfg = TransformConfig {
            ops: Some(vec![Op::Insert]),
            columns: vec![ColumnRule {
                exclude: vec!["pw".into()],
                ..rule(&["public.users"])
            }],
            ..Default::default()
        };
        let mut r = Arc::new(Transform::compile(&cfg, &[]).unwrap()).runner();
        assert_eq!(
            r.apply(users_change(Some(users_schema()))),
            Verdict::Filtered(crate::FilterReason::Op)
        );
    }

    #[test]
    fn transform_is_send_sync_and_runner_is_send() {
        fn send_sync<T: Send + Sync>() {}
        fn send<T: Send>() {}
        send_sync::<Transform>();
        send::<crate::Runner>();
    }

    #[test]
    fn message_changes_pass_through() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["*.*"])
        }]);
        let mut c = users_change(None);
        c.op = Op::Message;
        c.before = None;
        c.after = None;
        c.changed_cols = None;
        assert_eq!(delivered(r.apply(c.clone())), c);
    }

    // ----- shaping built-ins -----

    const KEY: &str = "aaaaaaaabbbbbbbb";

    fn t(s: &str) -> Value {
        Value::Text(s.into())
    }

    fn trow(vals: &[&str]) -> Row {
        Row(vals.iter().map(|v| t(v)).collect())
    }

    /// accounts(id key, email, phone, secret) at version 1.
    fn accounts_schema() -> Arc<TableSchema> {
        schema(
            1,
            &[
                ("id", Some(1)),
                ("email", None),
                ("phone", None),
                ("secret", None),
            ],
        )
    }

    /// An update of public.users: before has another phone.
    fn accounts_change() -> Change {
        let mut c = users_change(Some(accounts_schema()));
        c.key = trow(&["u1"]);
        c.before = Some(trow(&["u1", "alice@example.com", "5550001111", "s0"]));
        c.after = Some(trow(&["u1", "alice@example.com", "5551234567", "s1"]));
        c.changed_cols = Some(vec![2, 3]);
        c
    }

    fn hmac_hex(value: &str) -> String {
        use hmac::{KeyInit, Mac};
        let mut mac =
            <hmac::Hmac<sha2::Sha256> as KeyInit>::new_from_slice(KEY.as_bytes()).unwrap();
        mac.update(value.as_bytes());
        walle_core::payload::hex(&mac.finalize().into_bytes())
    }

    fn hash_spec(columns: &[&str]) -> Option<crate::HashSpec> {
        Some(crate::HashSpec {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            key: crate::Secret::new(KEY),
        })
    }

    fn compile_one_err(rule: ColumnRule) -> CompileError {
        let cfg = TransformConfig {
            columns: vec![rule],
            ..Default::default()
        };
        Transform::compile(&cfg, &[]).unwrap_err()
    }

    fn names(c: &Change) -> Vec<&str> {
        c.schema
            .as_ref()
            .unwrap()
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect()
    }

    #[test]
    fn rule_order_compute_then_shape_then_project() {
        let mut r = runner(vec![ColumnRule {
            compute: [(
                "email_domain".to_string(),
                "after.email.split('@')[1]".to_string(),
            )]
            .into(),
            mask: [(
                "phone".to_string(),
                MaskSpec {
                    keep_first: 0,
                    keep_last: 4,
                },
            )]
            .into(),
            hash: hash_spec(&["email"]),
            set: [("region".to_string(), json!("eu"))].into(),
            exclude: vec!["secret".into()],
            rename: [("email".to_string(), "email_hash".to_string())].into(),
            ..rule(&["public.users"])
        }]);
        let out = delivered(r.apply(accounts_change()));
        let hash = hmac_hex("alice@example.com");
        assert_eq!(
            out.after,
            Some(Row(vec![
                t("u1"),
                t(&hash),
                t("****4567"),
                t("example.com"),
                t("eu"),
            ]))
        );
        // Computed and static columns join `after` only (T7); before is shaped the same way.
        assert_eq!(
            out.before,
            Some(Row(vec![t("u1"), t(&hash), t("****1111")]))
        );
        assert_eq!(
            names(&out),
            ["id", "email_hash", "phone", "email_domain", "region"]
        );
        assert_eq!(out.changed_cols, Some(vec![2]));
        let j = v1(&out);
        assert_eq!(
            j["after"]["email_domain"],
            json!({"t": "text", "v": "example.com"})
        );
        assert!(!j.to_string().contains("alice"), "{j}");
        assert!(!j.to_string().contains("secret"), "{j}");
        assert!(j["before"].get("region").is_none());
    }

    #[test]
    fn key_column_shaped_in_payload_not_in_group_key() {
        let mut r = runner(vec![ColumnRule {
            hash: hash_spec(&["id"]),
            ..rule(&["public.users"])
        }]);
        let input = accounts_change();
        let group_key = input.group_key();
        let out = delivered(r.apply(input.clone()));
        let hash = hmac_hex("u1");
        assert_eq!(out.key, trow(&[&hash]));
        assert_eq!(out.before.as_ref().unwrap().0[0], t(&hash));
        assert_eq!(out.after.as_ref().unwrap().0[0], t(&hash));
        let j = v1(&out);
        assert_eq!(j["key"]["id"], json!({"t": "text", "v": hash}));
        // The worker takes the group key before the transform: the input's is unchanged, and the
        // output's would not be the same.
        assert_eq!(input.group_key(), group_key);
        assert_ne!(out.group_key(), group_key);
    }

    #[test]
    fn cast_applies_to_key_before_after_and_failure_names_column_and_types() {
        let mut r = runner(vec![ColumnRule {
            cast: [
                ("id".to_string(), CastType::Int),
                ("phone".to_string(), CastType::Int),
            ]
            .into(),
            ..rule(&["public.users"])
        }]);
        let mut c = accounts_change();
        c.key = trow(&["7"]);
        c.before = Some(trow(&["7", "a", "5550001111", "s"]));
        c.after = Some(trow(&["7", "a", "5551234567", "s"]));
        let out = delivered(r.apply(c));
        assert_eq!(out.key, Row(vec![Value::Int(7)]));
        assert_eq!(out.after.as_ref().unwrap().0[2], Value::Int(5_551_234_567));
        assert_eq!(out.before.as_ref().unwrap().0[0], Value::Int(7));
        let cols = &out.schema.as_ref().unwrap().columns;
        assert_eq!(cols[0].type_name, "int8");
        assert_eq!(cols[1].type_name, "text");

        let mut bad = accounts_change();
        bad.after = Some(trow(&["7", "a", "not-a-number-5551", "s"]));
        bad.key = trow(&["7"]);
        bad.before = None;
        match r.apply(bad) {
            Verdict::Failed(e) => {
                assert_eq!(e.stage, Stage::Columns);
                assert_eq!(e.message, "cannot cast column phone from text to int");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn compute_reads_source_names_and_any_result_type() {
        let compute = |src: &str| {
            runner(vec![ColumnRule {
                compute: [("c".to_string(), src.to_string())].into(),
                exclude: vec!["email".into()],
                ..rule(&["public.users"])
            }])
        };
        let out = |src: &str| {
            let c = delivered(compute(src).apply(accounts_change()));
            c.after.unwrap().0.pop().unwrap()
        };
        // Reads the excluded source column and `before` (R2).
        assert_eq!(out("after.email"), t("alice@example.com"));
        assert_eq!(
            out("before.phone + '/' + after.phone"),
            t("5550001111/5551234567")
        );
        assert_eq!(out("size(after.email)"), Value::Int(17));
        assert_eq!(out("size(after.email) > 3"), Value::Bool(true));
        assert_eq!(out("1.5"), Value::Float(1.5));
        assert_eq!(out("null"), Value::Null);
        assert_eq!(out("b'ab'"), Value::Bytes(bytes::Bytes::from_static(b"ab")));
        assert_eq!(
            out("[1, 'a', {'k': true}]"),
            Value::Json(json!([1, "a", {"k": true}]))
        );
        assert_eq!(out("5u"), Value::Int(5));
        assert_eq!(
            out("timestamp('2024-01-01T00:00:00Z')"),
            Value::TimestampTz(19_723 * 86_400 * 1_000_000)
        );
        // Failures are compute errors that never say a value.
        for src in ["9223372036854775808u", "after.nope", "duration('1s')"] {
            match compute(src).apply(accounts_change()) {
                Verdict::Failed(e) => {
                    assert_eq!(e.stage, Stage::Compute, "{src}");
                    assert!(e.message.starts_with("c: "), "{e}");
                    assert!(!e.message.contains("alice"), "{e}");
                }
                other => panic!("{src}: {other:?}"),
            }
        }
    }

    #[test]
    fn computed_and_static_columns_need_an_after() {
        let mut r = runner(vec![ColumnRule {
            compute: [("c".to_string(), "before.phone".to_string())].into(),
            set: [("s".to_string(), json!(1))].into(),
            ..rule(&["public.users"])
        }]);
        let mut delete = accounts_change();
        delete.op = Op::Delete;
        delete.after = None;
        let out = delivered(r.apply(delete));
        assert_eq!(out.after, None);
        assert_eq!(out.before.as_ref().unwrap().0.len(), 4);
        // The schema still lists them, after the source columns.
        assert_eq!(names(&out), ["id", "email", "phone", "secret", "c", "s"]);
    }

    #[test]
    fn set_values_are_scalars() {
        let mut r = runner(vec![ColumnRule {
            set: [
                ("a_text".to_string(), json!("x")),
                ("b_int".to_string(), json!(3)),
                ("c_float".to_string(), json!(0.5)),
                ("d_bool".to_string(), json!(true)),
                ("e_null".to_string(), json!(null)),
            ]
            .into(),
            ..rule(&["public.users"])
        }]);
        let out = delivered(r.apply(accounts_change()));
        let after = out.after.unwrap().0;
        assert_eq!(
            after[4..],
            [
                t("x"),
                Value::Int(3),
                Value::Float(0.5),
                Value::Bool(true),
                Value::Null
            ]
        );
    }

    #[test]
    fn shaped_column_without_a_value_is_untouched_and_null_stays_null() {
        let mut r = runner(vec![ColumnRule {
            mask: [("phone".to_string(), MaskSpec::default())].into(),
            hash: hash_spec(&["email"]),
            ..rule(&["public.users"])
        }]);
        let mut c = accounts_change();
        c.after = Some(Row(vec![t("u1"), Value::Null, Value::Null, t("s")]));
        let out = delivered(r.apply(c));
        assert_eq!(out.after.unwrap().0[1..3], [Value::Null, Value::Null]);
    }

    #[test]
    fn unknown_mask_or_hash_column_fails_and_unknown_cast_warns_once() {
        for rule_with in [
            ColumnRule {
                mask: [("phon".to_string(), MaskSpec::default())].into(),
                ..rule(&["public.users"])
            },
            ColumnRule {
                hash: hash_spec(&["emial"]),
                ..rule(&["public.users"])
            },
        ] {
            let mut r = runner(vec![rule_with]);
            match r.apply(accounts_change()) {
                Verdict::Failed(e) => {
                    assert_eq!(e.stage, Stage::Columns);
                    assert!(e.message.contains("does not have"), "{e}");
                    assert!(e.message.contains("public.users"), "{e}");
                }
                other => panic!("{other:?}"),
            }
        }
        let mut r = runner(vec![ColumnRule {
            cast: [("phon".to_string(), CastType::Int)].into(),
            ..rule(&["public.users"])
        }]);
        let mut out = None;
        let log = logged(|| {
            out = Some(delivered(r.apply(accounts_change())));
            let _ = r.apply(accounts_change());
        });
        assert_eq!(out.unwrap().after.unwrap().0[2], t("5551234567"));
        assert_eq!(log.matches("WARN").count(), 1, "{log}");
        assert!(log.contains("phon"), "{log}");
    }

    #[test]
    fn mask_on_key_column_fails() {
        let mut r = runner(vec![ColumnRule {
            mask: [("id".to_string(), MaskSpec::default())].into(),
            ..rule(&["public.users"])
        }]);
        match r.apply(accounts_change()) {
            Verdict::Failed(e) => {
                assert_eq!(e.stage, Stage::Columns);
                assert_eq!(
                    e.message,
                    "mask on key column id would merge distinct keys; use hash"
                );
            }
            other => panic!("{other:?}"),
        }
        // A hash on the key stays allowed.
        let mut r = runner(vec![ColumnRule {
            hash: hash_spec(&["id"]),
            ..rule(&["public.users"])
        }]);
        delivered(r.apply(accounts_change()));
    }

    #[test]
    fn cast_on_key_column_warns_once() {
        let mut r = runner(vec![ColumnRule {
            cast: [("id".to_string(), CastType::Int)].into(),
            ..rule(&["public.users"])
        }]);
        let change = || {
            let mut c = accounts_change();
            c.key = trow(&["7"]);
            c.before = None;
            c.after = Some(trow(&["7", "a", "5551234567", "s"]));
            c
        };
        let mut out = None;
        let log = logged(|| {
            out = Some(delivered(r.apply(change())));
            // Same (table, version) again: nothing more is logged.
            let _ = r.apply(change());
        });
        assert_eq!(out.unwrap().key, Row(vec![Value::Int(7)]));
        assert_eq!(log.matches("WARN").count(), 1, "{log}");
        assert!(
            log.contains(
                "cast on key column id re-keys records: partitioning still follows the source \
                 key, so the order across source keys that share a new key is not guaranteed"
            ),
            "{log}"
        );
        assert!(log.contains("column=id"), "{log}");
        assert!(log.contains("schema_version=1"), "{log}");
    }

    /// A rule with only include, exclude and rename reads no clock and records no duration; its
    /// runs and outputs are still counted (R14).
    #[test]
    fn projection_only_rule_reads_no_clock() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            rename: [("email".to_string(), "mail".to_string())].into(),
            ..rule(&["public.users"])
        }]);
        let timers = rule_timers();
        for _ in 0..3 {
            delivered(r.apply(users_change(Some(users_schema()))));
        }
        assert_eq!(rule_timers(), timers, "no clock read");
        let stats = r.take_rule_stats();
        assert_eq!(stats.len(), 1);
        let (label, elapsed, outputs) = &stats[0];
        assert_eq!(&**label, "columns[0]");
        assert_eq!(*elapsed, None, "no duration sample");
        assert_eq!(*outputs, 3);

        // The same rule with a transform step is timed.
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            set: [("region".to_string(), json!("eu"))].into(),
            ..rule(&["public.users"])
        }]);
        let timers = rule_timers();
        delivered(r.apply(users_change(Some(users_schema()))));
        assert_eq!(rule_timers() - timers, 1);
        assert!(r.take_rule_stats()[0].1.is_some());
    }

    #[test]
    fn mask_and_hash_of_an_array_with_nan_fail_the_change() {
        for rule_with in [
            ColumnRule {
                mask: [("phone".to_string(), MaskSpec::default())].into(),
                ..rule(&["public.users"])
            },
            ColumnRule {
                hash: hash_spec(&["phone"]),
                ..rule(&["public.users"])
            },
        ] {
            let mut r = runner(vec![rule_with]);
            let mut c = accounts_change();
            c.after = Some(Row(vec![
                t("u1"),
                t("e"),
                Value::Array(vec![Value::Float(f64::NAN)]),
                t("s"),
            ]));
            match r.apply(c) {
                Verdict::Failed(e) => {
                    assert_eq!(e.stage, Stage::Columns);
                    assert!(e.message.contains("column phone"), "{e}");
                    assert!(e.message.contains("no canonical text"), "{e}");
                }
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn computed_name_colliding_with_a_source_column_fails_the_change() {
        let mut r = runner(vec![ColumnRule {
            compute: [("phone".to_string(), "'x'".to_string())].into(),
            ..rule(&["public.users"])
        }]);
        match r.apply(accounts_change()) {
            Verdict::Failed(e) => {
                assert_eq!(e.stage, Stage::Columns);
                assert!(e.message.contains("phone is already a column"), "{e}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn compile_errors() {
        let m = |name: &str, keep_last| {
            (
                name.to_string(),
                MaskSpec {
                    keep_first: 0,
                    keep_last,
                },
            )
        };
        let e = compile_one_err(ColumnRule {
            mask: [m("phone", 4)].into(),
            hash: hash_spec(&["email", "phone"]),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].hash.columns[1]");
        assert!(e.message.contains("is shaped twice"), "{e}");

        let e = compile_one_err(ColumnRule {
            cast: [("phone".to_string(), CastType::Int)].into(),
            mask: [m("phone", 4)].into(),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].mask.phone");
        assert!(e.message.contains("is shaped twice"), "{e}");

        let e = compile_one_err(ColumnRule {
            hash: hash_spec(&["email", "email"]),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].hash.columns[1]");

        let e = compile_one_err(ColumnRule {
            compute: [("x".to_string(), "1".to_string())].into(),
            set: [("x".to_string(), json!(2))].into(),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].set.x");
        assert!(e.message.contains("already a column"), "{e}");

        let e = compile_one_err(ColumnRule {
            set: [("x".to_string(), json!(2))].into(),
            rename: [("email".to_string(), "x".to_string())].into(),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].rename.email");
        assert!(e.message.contains("already a column"), "{e}");

        let e = compile_one_err(ColumnRule {
            hash: Some(crate::HashSpec {
                columns: vec!["email".into()],
                key: crate::Secret::new("short-key-15byte"[..15].to_string()),
            }),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].hash.key");
        assert_eq!(e.message, "hash.key must be at least 16 bytes");
        assert!(!e.to_string().contains("short-key"), "{e}");

        for bad in [json!({"a": 1}), json!([1, 2])] {
            let e = compile_one_err(ColumnRule {
                set: [("region".to_string(), bad)].into(),
                ..rule(&["public.users"])
            });
            assert_eq!(e.field, "columns[0].set.region");
            assert_eq!(e.message, "set values must be scalars");
        }
        let e = compile_one_err(ColumnRule {
            set: [("n".to_string(), json!(u64::MAX))].into(),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].set.n");

        let e = compile_one_err(ColumnRule {
            compute: [("c".to_string(), "after.x +".to_string())].into(),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].compute.c");

        let e = compile_one_err(ColumnRule {
            compute: [("c".to_string(), "nope + 1".to_string())].into(),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].compute.c");
        assert!(e.message.contains("unknown variable"), "{e}");

        let e = compile_one_err(ColumnRule {
            hash: hash_spec(&[]),
            ..rule(&["public.users"])
        });
        assert_eq!(e.field, "columns[0].hash.columns");
    }

    /// Whether any 8-byte window of `KEY` appears in `text`.
    fn leaks_key(text: &str) -> bool {
        KEY.as_bytes()
            .windows(8)
            .any(|w| text.contains(std::str::from_utf8(w).unwrap()))
    }

    #[test]
    fn hash_key_never_printed() {
        let cfg = TransformConfig {
            columns: vec![ColumnRule {
                hash: hash_spec(&["email"]),
                cast: [("typo".to_string(), CastType::Int)].into(),
                compute: [("c".to_string(), "after.nope".to_string())].into(),
                ..rule(&["public.users"])
            }],
            ..Default::default()
        };
        let transform = Transform::compile(&cfg, &[]).unwrap();
        assert!(!leaks_key(&format!("{transform:?}")), "{transform:?}");
        assert!(
            !leaks_key(&format!("{cfg:?} {:#?}", cfg.columns)),
            "{cfg:?}"
        );
        assert_eq!(
            serde_json::to_string(&cfg.columns[0].hash.as_ref().unwrap().key).unwrap(),
            "\"<redacted>\""
        );

        // Every WARN and every verdict, failed or delivered.
        let mut runner = Arc::new(transform).runner();
        let mut verdicts = Vec::new();
        let log = logged(|| {
            verdicts.push(runner.apply(accounts_change()));
            let mut other = accounts_change();
            other.schema = None;
            verdicts.push(runner.apply(other));
        });
        assert!(log.contains("WARN") && log.contains("typo"), "{log}");
        assert!(!leaks_key(&log), "{log}");
        assert!(!leaks_key(&format!("{verdicts:?}")), "{verdicts:?}");

        // The same rule without the failing compute delivers a hash, not the key.
        let mut ok = runner_of_hash();
        let out = delivered(ok.apply(accounts_change()));
        assert!(!leaks_key(&format!("{out:?}")));

        // Compile errors: a duplicate column, and a key that is too short.
        let e = compile_one_err(ColumnRule {
            hash: hash_spec(&["email", "email"]),
            ..rule(&["public.users"])
        });
        assert!(!leaks_key(&format!("{e:?}{e}")), "{e}");
        let e = compile_one_err(ColumnRule {
            hash: Some(crate::HashSpec {
                columns: vec!["email".into()],
                key: crate::Secret::new(&KEY[..15]),
            }),
            ..rule(&["public.users"])
        });
        assert!(!leaks_key(&format!("{e:?}{e}")), "{e}");
    }

    fn runner_of_hash() -> crate::Runner {
        runner(vec![ColumnRule {
            hash: hash_spec(&["email"]),
            ..rule(&["public.users"])
        }])
    }
}
