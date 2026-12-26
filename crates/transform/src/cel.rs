//! CEL filter and route expressions (R1, R2), and the expressions of column rules.
//!
//! One [`Env`] per transform; per change, one [`Context`] over a [`Resolver`] that converts each
//! variable from the change only when the expression reads it, at most once per evaluation, and
//! borrows text from the change instead of copying it.
//!
//! The variables are the change as read (R2). `drop_if`, `explode` and `route` also read `out`:
//! the output as it will be delivered, a map with the same keys as the variables, holding only
//! the keys the expressions select (`out.after`) unless one reads `out` as a whole.
//!
//! Load-time checks stand in for a type checker (R1): syntax, every variable is declared (or bound
//! by a macro), every function is registered or an operator. Result types are checked at
//! evaluation.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use ::cel::common::ast::{EntryExpr, Expr, IdedExpr, operators};
use ::cel::common::types::{
    CelBool, CelBytes, CelDouble, CelDuration, CelInt, CelList, CelMap, CelMapKey, CelNull,
    CelString, CelTimestamp, CelUInt,
};
use ::cel::common::value::{CowVal, Val};
use ::cel::context::VariableResolver;
use ::cel::objects::Key;
use ::cel::{Context, Env, Program};
use chrono::{DateTime, FixedOffset};
use walle_core::payload::positional_name;
use walle_core::{Change, Op, Origin, Route, RouteField, RouteKind, RouteValue, Value};

use crate::{CompileError, Stage, TransformError};

/// The variables an expression may read, in the order error messages list them.
const VARIABLES: [&str; 12] = [
    "op",
    "source",
    // The change's namespace; `namespace` is a reserved word in CEL (R10).
    "schema",
    "table",
    "key",
    "before",
    "after",
    "changed",
    "schema_version",
    "txn",
    "origin",
    // What the change was enriched with (16b): not readable in `filter` or `join_on`.
    "enriched",
];

/// Indexes into [`VARIABLES`] that are the same for every change of one key: `source`, `schema`,
/// `table` and `key`. A route built only from these keeps a key on one target.
const KEY_STABLE_VARIABLES: [usize; 4] = [1, 2, 3, 4];

/// Indexes into [`VARIABLES`] that a column rule can change: `key`, `before`, `after` and
/// `changed`. The others read the same from the change as read and from its outputs.
const ROW_VARIABLES: [usize; 4] = [4, 5, 6, 7];

/// The output as it will be delivered; only in `drop_if`, `explode` and `route`.
const OUT: &str = "out";

const OUT_ONLY: &str = "`out` is only available in drop_if, explode and route";

/// The variable holding a change's enrichment rows (E6).
const ENRICHED: &str = "enriched";

const ENRICHED_NOT_HERE: &str = "`enriched` is not available in filter or join_on";

/// Which of [`VARIABLES`] an expression reads, or selects from `out`.
type Reads = [bool; VARIABLES.len()];

/// Operators and internal calls the parser and macros produce; not looked up in the `Env`.
const OPERATORS: [&str; 22] = [
    operators::CONDITIONAL,
    operators::LOGICAL_AND,
    operators::LOGICAL_OR,
    operators::LOGICAL_NOT,
    operators::SUBSTRACT,
    operators::ADD,
    operators::MULTIPLY,
    operators::DIVIDE,
    operators::MODULO,
    operators::EQUALS,
    operators::NOT_EQUALS,
    operators::GREATER_EQUALS,
    operators::LESS_EQUALS,
    operators::GREATER,
    operators::LESS,
    operators::NEGATE,
    operators::INDEX,
    operators::OPT_INDEX,
    operators::OPT_SELECT,
    operators::NOT_STRICTLY_FALSE,
    operators::IN,
    "cel.@block",
];

/// One compiled expression. No `Debug`: the program's literals can hold an interpolated value.
struct Expression {
    program: Program,
    /// Which of [`VARIABLES`] it reads.
    reads: Reads,
    /// The keys of `out` it reads; `None` when it never reads `out`.
    out: Option<Reads>,
}

impl Expression {
    /// Whether it reads `key`, `before`, `after` or `changed` of the change as read.
    fn reads_rows(&self) -> bool {
        ROW_VARIABLES.iter().any(|&i| self.reads[i])
    }
}

/// The union of the `out` keys `exprs` read; `None` when none reads `out`.
fn out_union<'e>(exprs: impl IntoIterator<Item = &'e Expression>) -> Option<Reads> {
    exprs.into_iter().filter_map(|e| e.out).reduce(|mut a, b| {
        for (a, b) in a.iter_mut().zip(b) {
            *a |= b;
        }
        a
    })
}

struct RouteExpr {
    name: String,
    kind: RouteKind,
    expr: Expression,
}

/// A pipeline's compiled filter and route expressions.
pub(crate) struct Cel {
    env: Arc<Env>,
    filter: Option<Expression>,
    route: Vec<RouteExpr>,
    /// The keys of `out` the route expressions read.
    route_out: Option<Reads>,
}

/// Names the expressions, never their compiled programs: a program's literals can hold a value
/// interpolated into the expression at config load.
impl std::fmt::Debug for Cel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let compiled = format_args!("<compiled>");
        let route: Vec<&str> = self.route.iter().map(|r| r.name.as_str()).collect();
        f.debug_struct("Cel")
            .field("filter", &self.filter.as_ref().map(|_| compiled))
            .field("route", &route)
            .finish_non_exhaustive()
    }
}

pub(crate) fn env() -> Env {
    let mut env = Env::stdlib();
    for ext in [
        ::cel::extensions::strings,
        ::cel::extensions::math,
        ::cel::extensions::lists,
        ::cel::extensions::sets,
        ::cel::extensions::encoders,
        ::cel::extensions::bindings,
    ] {
        env.add_extension(ext)
            .expect("CEL extensions register without conflicts");
    }
    env
}

impl Cel {
    /// Compiles `filter` and every `route` key; `None` when there are none.
    pub(crate) fn compile(
        filter: Option<&str>,
        route: &BTreeMap<String, String>,
        route_fields: &[RouteField],
    ) -> Result<Option<Cel>, CompileError> {
        if filter.is_none() && route.is_empty() {
            return Ok(None);
        }
        // Field names first: they are cheaper to fix than expressions.
        let mut fields = Vec::with_capacity(route.len());
        for name in route.keys() {
            let Some(field) = route_fields.iter().find(|f| f.name == name) else {
                let message = if route_fields.is_empty() {
                    "this sink takes no route fields".to_owned()
                } else {
                    let names: Vec<_> = route_fields.iter().map(|f| f.name).collect();
                    format!(
                        "sink does not route by {name} (it routes by: {})",
                        names.join(", ")
                    )
                };
                return Err(CompileError {
                    field: format!("route.{name}"),
                    message,
                });
            };
            fields.push(*field);
        }
        let env = env();
        let filter = filter
            .map(|src| compile_one(&env, "filter", src, false, false))
            .transpose()?;
        let route = route
            .iter()
            .zip(fields)
            .map(|((name, src), field)| {
                Ok(RouteExpr {
                    name: name.clone(),
                    kind: field.kind,
                    expr: compile_one(&env, &format!("route.{name}"), src, true, true)?,
                })
            })
            .collect::<Result<Vec<_>, CompileError>>()?;
        let route_out = out_union(route.iter().map(|r| &r.expr));
        Ok(Some(Cel {
            env: Arc::new(env),
            filter,
            route,
            route_out,
        }))
    }

    /// Whether a route expression reads `out`, or any variable other than `source`, `schema`,
    /// `table` and `key`.
    pub(crate) fn route_may_split_keys(&self) -> bool {
        self.route.iter().any(|r| {
            r.expr.out.is_some()
                || r.expr
                    .reads
                    .iter()
                    .enumerate()
                    .any(|(i, &read)| read && !KEY_STABLE_VARIABLES.contains(&i))
        })
    }

    pub(crate) fn has_route(&self) -> bool {
        !self.route.is_empty()
    }

    /// Whether a route expression reads a row of the change as read (`key`, `before`, `after`
    /// or `changed`), which a column rule may reshape.
    pub(crate) fn route_reads_rows(&self) -> bool {
        self.route.iter().any(|r| r.expr.reads_rows())
    }

    /// Whether a route expression reads `out`. When none does, the route is the same for every
    /// output of one change, and is evaluated once, on the change as read, before shaping.
    pub(crate) fn route_reads_out(&self) -> bool {
        self.route_out.is_some()
    }

    /// Evaluates the filter on `change` as read (R2): `true` keeps it.
    pub(crate) fn filter(&self, change: &Change) -> Result<bool, TransformError> {
        let Some(filter) = &self.filter else {
            return Ok(true);
        };
        let resolver = Resolver::new(change);
        let mut ctx = Context::with_env(Arc::clone(&self.env));
        ctx.set_variable_resolver(&resolver);
        let fail = |message| TransformError {
            stage: Stage::Filter,
            message,
        };
        match filter.program.execute(&ctx) {
            Ok(::cel::Value::Bool(keep)) => Ok(keep),
            Ok(other) => Err(fail(format!(
                "filter returned {}, not bool",
                type_name(&other)
            ))),
            Err(err) => Err(fail(eval_message(&self.env, &err))),
        }
    }

    /// Evaluates the route expressions for one output: the variables are the change as read
    /// (`read`, R2), `out` is `output`. `None`: no route field was set.
    pub(crate) fn route(
        &self,
        read: &Change,
        output: &Change,
    ) -> Result<Option<Route>, TransformError> {
        let resolver = Resolver::with_out(read, output, self.route_out);
        let mut ctx = Context::with_env(Arc::clone(&self.env));
        ctx.set_variable_resolver(&resolver);
        let mut fields = BTreeMap::new();
        for r in &self.route {
            let fail = |message| TransformError {
                stage: Stage::Route,
                message,
            };
            let name = &r.name;
            let value = match r.expr.program.execute(&ctx) {
                Ok(value) => value,
                Err(err) => return Err(fail(format!("{name}: {}", eval_message(&self.env, &err)))),
            };
            let value = match (r.kind, value) {
                (_, ::cel::Value::Null) => continue,
                (RouteKind::Text, ::cel::Value::String(s)) => {
                    RouteValue::Text(Arc::unwrap_or_clone(s))
                }
                (RouteKind::Map, ::cel::Value::Map(map)) => {
                    RouteValue::Map(string_map(name, &map.map).map_err(fail)?)
                }
                (kind, other) => {
                    let want = match kind {
                        RouteKind::Text => "string",
                        RouteKind::Map => "map",
                    };
                    return Err(fail(format!(
                        "{name} returned {}, not {want}",
                        type_name(&other)
                    )));
                }
            };
            fields.insert(name.clone(), value);
        }
        Ok((!fields.is_empty()).then_some(Route(fields)))
    }
}

/// A compiled `compute` expression: any result type is allowed. No `Debug` of the program: its
/// literals can hold an interpolated value.
pub(crate) struct ValueExpr {
    env: Arc<Env>,
    expr: Expression,
}

impl std::fmt::Debug for ValueExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ValueExpr(<compiled>)")
    }
}

impl Cel {
    /// Compiles `src` as a value expression for the config path `field`; `out` is readable only
    /// with `allow_out`.
    pub(crate) fn compile_value(
        env: &Arc<Env>,
        field: &str,
        src: &str,
        allow_out: bool,
    ) -> Result<ValueExpr, CompileError> {
        Ok(ValueExpr {
            env: Arc::clone(env),
            expr: compile_one(env, field, src, allow_out, true)?,
        })
    }

    /// Compiles `src` as an enrichment's `join_on` for the config path `field`: it reads the
    /// change as read, never `out` or `enriched`.
    pub(crate) fn compile_join(
        env: &Arc<Env>,
        field: &str,
        src: &str,
    ) -> Result<JoinExpr, CompileError> {
        let expr = compile_one(env, field, src, false, false)?;
        // `after.customer_id`, `before.a.b`: a plain select chain from a row.
        let row_select = qualified_name(expr.program.expression())
            .is_some_and(|s| s.len() > 1 && matches!(s[0], "before" | "after"));
        Ok(JoinExpr {
            value: ValueExpr {
                env: Arc::clone(env),
                expr,
            },
            row_select,
        })
    }
}

/// A compiled `join_on`. No `Debug` of the program: its literals can hold an interpolated
/// value.
#[derive(Debug)]
pub(crate) struct JoinExpr {
    value: ValueExpr,
    /// Whether the whole expression is a plain select chain from `before` or `after`, which
    /// is absent (null) when that row is null.
    row_select: bool,
}

/// What a `join_on` gave for one change.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Join {
    /// The join value's canonical text; `None` for null, or a select from a null row.
    Value(Option<String>),
    /// It selected a key the row lacks (a likely typo): null, named here for the WARN.
    Missing(String),
}

impl ValueExpr {
    /// Whether it reads a row of the change as read: see [`Cel::route_reads_rows`].
    pub(crate) fn reads_rows(&self) -> bool {
        self.expr.reads_rows()
    }

    /// Evaluates it with the variables of `read` (R2) and `output` as `out`. The error is
    /// `cel: …`, naming no value.
    fn execute(&self, read: &Change, output: &Change) -> Result<::cel::Value, String> {
        let resolver = Resolver::with_out(read, output, self.expr.out);
        let mut ctx = Context::with_env(Arc::clone(&self.env));
        ctx.set_variable_resolver(&resolver);
        self.expr
            .program
            .execute(&ctx)
            .map_err(|err| eval_message(&self.env, &err))
    }

    /// `drop_if`: whether the change is dropped.
    pub(crate) fn drop_if(&self, read: &Change, output: &Change) -> Result<bool, String> {
        match self.execute(read, output) {
            Ok(::cel::Value::Bool(drop)) => Ok(drop),
            Ok(other) => Err(format!("drop_if returned {}, not bool", type_name(&other))),
            Err(message) => Err(format!("drop_if: {message}")),
        }
    }

    /// `explode`: the elements, in list order, as column values.
    pub(crate) fn explode(&self, read: &Change, output: &Change) -> Result<Vec<Value>, String> {
        match self.execute(read, output) {
            Ok(::cel::Value::List(items)) => items
                .iter()
                .enumerate()
                .map(|(i, item)| {
                    to_value(item).map_err(|why| format!("explode: element {i}: {why}"))
                })
                .collect(),
            Ok(other) => Err(format!("explode returned {}, not list", type_name(&other))),
            Err(message) => Err(format!("explode: {message}")),
        }
    }
}

impl JoinExpr {
    /// `join_on` on `change` as read, with the variables every expression sees: the join
    /// value's canonical text (an int or uint in decimal, a string as itself: text, a uuid or a
    /// decimal; a bool as `true` or `false`), or `None` for null. Absent is null too (T7), in
    /// exactly two cases: the expression is a plain select chain from a null row
    /// (`after.customer_id` of a delete), or it selects a missing key ([`Join::Missing`]). Any
    /// other type is an error, as is any other evaluation error (`has()` on a null row, a null
    /// select inside a larger expression).
    pub(crate) fn join_value(&self, change: &Change) -> Result<Join, String> {
        use ::cel::ExecutionError as E;
        use ::cel::Value as C;
        let env = &self.value.env;
        let resolver = Resolver::new(change);
        let mut ctx = Context::with_env(Arc::clone(env));
        ctx.set_variable_resolver(&resolver);
        let text = match self.value.expr.program.execute(&ctx) {
            Ok(C::Null) => None,
            Ok(C::Int(i)) => Some(i.to_string()),
            Ok(C::UInt(u)) => Some(u.to_string()),
            Ok(C::String(s)) => Some(s.to_string()),
            Ok(C::Bool(b)) => Some(b.to_string()),
            Ok(other) => {
                return Err(format!(
                    "join_on returned {}; use int, text, uuid, decimal or bool",
                    type_name(&other)
                ));
            }
            Err(E::NoSuchKey(key)) => return Ok(Join::Missing(key.to_string())),
            Err(E::NoSuchOverload(overload))
                if self.row_select
                    && overload.function() == "_._"
                    && overload
                        .argument_types()
                        .first()
                        .is_some_and(|t| known_type(t) == "null") =>
            {
                None
            }
            Err(err) => return Err(format!("join_on: {}", eval_message(env, &err))),
        };
        Ok(Join::Value(text))
    }
}

/// Evaluates every `(name, expression)` on `change` as read (R2), in order. The error names the
/// column and the problem, never a value.
pub(crate) fn eval_values(
    exprs: &[(String, ValueExpr)],
    change: &Change,
) -> Result<Vec<Value>, String> {
    let resolver = Resolver::new(change);
    exprs
        .iter()
        .map(|(name, e)| {
            let mut ctx = Context::with_env(Arc::clone(&e.env));
            ctx.set_variable_resolver(&resolver);
            let value = e
                .expr
                .program
                .execute(&ctx)
                .map_err(|err| format!("{name}: {}", eval_message(&e.env, &err)))?;
            to_value(&value).map_err(|why| format!("{name}: {why}"))
        })
        .collect()
}

/// A CEL result as a column value: bool, int, double and string as themselves, a uint as an int
/// (an error above `i64::MAX`), bytes, null, a timestamp as a timestamp with time zone, a list or
/// map as JSON.
fn to_value(value: &::cel::Value) -> Result<Value, String> {
    use ::cel::Value as C;
    Ok(match value {
        C::Null => Value::Null,
        C::Bool(b) => Value::Bool(*b),
        C::Int(i) => Value::Int(*i),
        C::UInt(u) => {
            Value::Int(i64::try_from(*u).map_err(|_| "uint result does not fit an int".to_owned())?)
        }
        C::Float(f) => Value::Float(*f),
        C::String(s) => Value::Text(s.to_string()),
        C::Bytes(b) => Value::Bytes(b.to_vec().into()),
        C::Timestamp(t) => Value::TimestampTz(t.timestamp_micros()),
        C::List(_) | C::Map(_) => Value::Json(to_json(value)?),
        other => return Err(format!("{} result is not a column value", type_name(other))),
    })
}

fn to_json(value: &::cel::Value) -> Result<serde_json::Value, String> {
    use ::cel::Value as C;
    use serde_json::Value as J;
    Ok(match value {
        C::Null => J::Null,
        C::Bool(b) => J::Bool(*b),
        C::Int(i) => J::from(*i),
        C::UInt(u) => J::from(*u),
        C::Float(f) => J::Number(
            serde_json::Number::from_f64(*f)
                .ok_or_else(|| "a non-finite double cannot be JSON".to_owned())?,
        ),
        C::String(s) => J::String(s.to_string()),
        C::Bytes(b) => J::String(walle_core::payload::hex(b)),
        C::Timestamp(t) => J::String(t.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
        C::List(items) => J::Array(items.iter().map(to_json).collect::<Result<_, _>>()?),
        C::Map(map) => {
            // Sorted, so the JSON never depends on hash order.
            let mut entries = map
                .map
                .iter()
                .map(|(k, v)| {
                    let key = match k {
                        Key::String(s) => s.to_string(),
                        Key::Int(i) => i.to_string(),
                        Key::Uint(u) => u.to_string(),
                        Key::Bool(b) => b.to_string(),
                    };
                    Ok((key, to_json(v)?))
                })
                .collect::<Result<Vec<_>, String>>()?;
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            J::Object(entries.into_iter().collect())
        }
        other => return Err(format!("a {} cannot be JSON", type_name(other))),
    })
}

fn string_map(
    name: &str,
    map: &std::collections::HashMap<Key, ::cel::Value>,
) -> Result<BTreeMap<String, String>, String> {
    map.iter()
        .map(|(k, v)| {
            let Key::String(k) = k else {
                let kind = match k {
                    Key::Int(_) => "int",
                    Key::Uint(_) => "uint",
                    Key::Bool(_) => "bool",
                    Key::String(_) => unreachable!("matched above"),
                };
                return Err(format!("{name} has a {kind} key, not string"));
            };
            match v {
                ::cel::Value::String(v) => Ok((k.to_string(), v.to_string())),
                // Not the key: it may be a value interpolated into the expression, or data.
                other => Err(format!(
                    "{name}: a value is {}, not string",
                    type_name(other)
                )),
            }
        })
        .collect()
}

/// The CEL name of a value's type.
fn type_name(value: &::cel::Value) -> &'static str {
    use ::cel::Value as C;
    match value {
        C::List(_) => "list",
        C::Map(_) => "map",
        C::Function(..) => "function",
        C::Int(_) => "int",
        C::UInt(_) => "uint",
        C::Float(_) => "double",
        C::String(_) => "string",
        C::Bytes(_) => "bytes",
        C::Bool(_) => "bool",
        C::Duration(_) => "duration",
        C::Timestamp(_) => "timestamp",
        C::Opaque(_) => "opaque",
        C::Struct(_) => "struct",
        C::Null => "null",
    }
}

/// An evaluation error, by kind and the types involved only (`cel: no such key`,
/// `cel: unsupported operator add (string, int)`).
///
/// `cel`'s own message quotes values (`String("Bearer …")`), keys and function messages, any of
/// which can be data or a `${NAME}` value interpolated into the expression at config load; this
/// message reaches the WARN log, the parked change's `last_error`, `walle dlq` and the API. So it
/// never holds a value, a key or field name, a function's message or the expression: only the
/// variant, CEL type names, static operator names, registered function names and counts.
#[allow(deprecated)] // The deprecated variants are still raised by some paths; name them too.
fn eval_message(env: &Env, err: &::cel::ExecutionError) -> String {
    use ::cel::ExecutionError as E;
    let t = type_name;
    let message = match err {
        E::InvalidArgumentCount { expected, actual } => {
            format!("invalid argument count (expected {expected}, got {actual})")
        }
        E::UnsupportedTargetType { target } => format!("invalid argument type ({})", t(target)),
        E::NotSupportedAsMethod { method, target } => match function_name(env, method) {
            Some(method) => format!("method {method} not supported on {}", t(target)),
            None => format!("method not supported on {}", t(target)),
        },
        E::UnsupportedKeyType(key) => format!("unsupported map key type ({})", t(key)),
        E::UnexpectedType { got, want } => format!(
            "type mismatch (got {}, want {})",
            known_type(got),
            known_type(want)
        ),
        E::NoSuchKey(_) => "no such key".to_owned(),
        E::NoSuchOverload(overload) => {
            let types: Vec<_> = overload
                .argument_types()
                .iter()
                .map(|a| known_type(a))
                .collect();
            match function_name(env, overload.function()) {
                Some(f) => format!("no matching overload for {f} ({})", types.join(", ")),
                None => format!("no matching overload ({})", types.join(", ")),
            }
        }
        E::UndeclaredReference(_) => "undeclared reference".to_owned(),
        E::MissingArgumentOrTarget => "missing argument or target".to_owned(),
        E::ValuesNotComparable(a, b) => {
            format!("values not comparable ({} vs {})", t(a), t(b))
        }
        E::UnsupportedUnaryOperator(op, v) => format!("unsupported operator {op} ({})", t(v)),
        E::UnsupportedBinaryOperator(op, a, b) => {
            format!("unsupported operator {op} ({}, {})", t(a), t(b))
        }
        E::UnsupportedMapIndex(index) => format!("unsupported map index ({})", t(index)),
        E::UnsupportedListIndex(index) => format!("unsupported list index ({})", t(index)),
        E::UnsupportedIndex(index, target) => {
            format!("cannot index {} with {}", t(target), t(index))
        }
        E::UnsupportedFunctionCallIdentifierType(_) => "unsupported function call".to_owned(),
        E::UnsupportedFieldsConstruction(_) => "unsupported fields construction".to_owned(),
        E::FunctionError { function, .. } => match function_name(env, function) {
            Some(f) => format!("function {f} failed"),
            None => "function failed".to_owned(),
        },
        E::DivisionByZero(_) => "division by zero".to_owned(),
        E::RemainderByZero(_) => "remainder by zero".to_owned(),
        E::Overflow(op, a, b) => format!("overflow in {op} ({}, {})", t(a), t(b)),
        E::IndexOutOfBounds(_) => "index out of bounds".to_owned(),
        E::DuplicateKey(_) => "duplicate map key".to_owned(),
        E::InternalError(_) => "internal error".to_owned(),
        E::Interrupted => "evaluation interrupted".to_owned(),
        E::IterationBudgetExceeded { limit } => format!("iteration budget of {limit} exceeded"),
        _ => "evaluation error".to_owned(),
    };
    format!("cel: {message}")
}

/// A function or operator name `cel` reports, when it is a fixed one: an operator (by a
/// readable name) or a function the environment registers. `None` for any other text, which
/// could have come from the expression.
fn function_name<'a>(env: &Env, name: &'a str) -> Option<&'a str> {
    let operator = match name {
        operators::ADD => "add",
        operators::SUBSTRACT => "sub",
        operators::MULTIPLY => "mul",
        operators::DIVIDE => "div",
        operators::MODULO => "rem",
        operators::EQUALS => "eq",
        operators::NOT_EQUALS => "ne",
        operators::LESS => "lt",
        operators::LESS_EQUALS => "le",
        operators::GREATER => "gt",
        operators::GREATER_EQUALS => "ge",
        operators::NEGATE => "neg",
        operators::LOGICAL_NOT => "not",
        operators::LOGICAL_AND => "and",
        operators::LOGICAL_OR => "or",
        operators::CONDITIONAL => "conditional",
        operators::INDEX => "index",
        operators::OPT_INDEX => "optional index",
        operators::OPT_SELECT => "optional select",
        operators::IN => "in",
        _ => return env.function(name).is_some().then_some(name),
    };
    Some(operator)
}

/// A type name `cel` reports as text, when it is a CEL type name; `other` for any other text,
/// which can be a value's debug form.
fn known_type(name: &str) -> &'static str {
    match name {
        "bool" => "bool",
        "bytes" => "bytes",
        "double" => "double",
        "int" => "int",
        "uint" => "uint",
        "string" => "string",
        "list" => "list",
        "map" => "map",
        "null" | "null_type" => "null",
        "type" => "type",
        "dyn" => "dyn",
        "optional_type" => "optional",
        "timestamp" | "google.protobuf.Timestamp" => "timestamp",
        "duration" | "google.protobuf.Duration" => "duration",
        "google.protobuf.Any" => "any",
        _ => "other",
    }
}

fn compile_one(
    env: &Env,
    field: &str,
    src: &str,
    allow_out: bool,
    allow_enriched: bool,
) -> Result<Expression, CompileError> {
    let err = |message| CompileError {
        field: field.to_owned(),
        message,
    };
    let program = env.compile(src).map_err(|e| {
        let e = e.to_string();
        if e.contains("reserved identifier: namespace") {
            err(format!(
                "`{src}`: `namespace` is a reserved word in CEL; write `schema` for the \
                 change's namespace\n{e}"
            ))
        } else {
            err(format!("`{src}`: {e}"))
        }
    })?;
    let (reads, out) = check(env, &program, allow_out, allow_enriched).map_err(err)?;
    Ok(Expression {
        program,
        reads,
        out,
    })
}

/// R1: every variable is declared, a macro-bound name, a type name or the namespace of a
/// registered function (`math` in `math.abs(x)`); every function is registered or an operator.
/// `out` is declared only with `allow_out`, `enriched` only with `allow_enriched`. Returns what
/// it reads, and which keys of `out`.
fn check(
    env: &Env,
    program: &Program,
    allow_out: bool,
    allow_enriched: bool,
) -> Result<(Reads, Option<Reads>), String> {
    let mut calls = Calls::default();
    walk(env, program.expression(), &mut calls);
    let references = program.references();
    let mut variables = references.variables();
    variables.sort_unstable();
    let mut reads = [false; VARIABLES.len()];
    let mut out = None;
    for name in variables {
        if name == ENRICHED && !allow_enriched {
            return Err(ENRICHED_NOT_HERE.to_owned());
        }
        if let Some(i) = VARIABLES.iter().position(|v| *v == name) {
            reads[i] = true;
        } else if name == OUT {
            if !allow_out {
                return Err(OUT_ONLY.to_owned());
            }
            let mut keys = [false; VARIABLES.len()];
            out_keys(program.expression(), &mut keys);
            out = Some(keys);
        } else if !calls.namespaces.contains(name) && env.types().find_type(name).is_none() {
            if let Some(function) = calls.unresolved.get(name) {
                return Err(format!("unknown function {function}"));
            }
            return Err(format!(
                "unknown variable {name} (known: {})",
                VARIABLES.join(", ")
            ));
        }
    }
    for name in calls.functions {
        if env.function(name).is_none() && !OPERATORS.contains(&name) {
            return Err(format!("unknown function {name}"));
        }
    }
    Ok((reads, out))
}

/// Marks in `keys` the keys of `out` that `expr` selects (`out.after`, `has(out.after)`); every
/// key when it reads `out` any other way (`out['after']`, `out` itself). A macro's own variable
/// named `out` is counted too, which only builds more of `out` than needed.
fn out_keys(expr: &IdedExpr, keys: &mut Reads) {
    match &expr.expr {
        Expr::Select(select) => match &select.operand.expr {
            Expr::Ident(name) if name == OUT => {
                if let Some(i) = VARIABLES.iter().position(|v| *v == select.field) {
                    keys[i] = true;
                }
            }
            _ => out_keys(&select.operand, keys),
        },
        Expr::Ident(name) if name == OUT => *keys = [true; VARIABLES.len()],
        Expr::Call(call) => {
            if let Some(target) = &call.target {
                out_keys(target, keys);
            }
            for arg in &call.args {
                out_keys(arg, keys);
            }
        }
        Expr::Comprehension(c) => {
            for e in [
                &c.iter_range,
                &c.accu_init,
                &c.loop_cond,
                &c.loop_step,
                &c.result,
            ] {
                out_keys(e, keys);
            }
        }
        Expr::List(list) => {
            for e in &list.elements {
                out_keys(e, keys);
            }
        }
        Expr::Map(map) => {
            for entry in &map.entries {
                out_keys_entry(&entry.expr, keys);
            }
        }
        Expr::Struct(s) => {
            for entry in &s.entries {
                out_keys_entry(&entry.expr, keys);
            }
        }
        Expr::Unspecified | Expr::Ident(_) | Expr::Literal(_) => {}
    }
}

fn out_keys_entry(entry: &EntryExpr, keys: &mut Reads) {
    match entry {
        EntryExpr::StructField(field) => out_keys(&field.value, keys),
        EntryExpr::MapEntry(entry) => {
            out_keys(&entry.key, keys);
            out_keys(&entry.value, keys);
        }
    }
}

/// The segments of the qualified name `expr` spells (`a.b.c`), root first.
fn qualified_name(expr: &IdedExpr) -> Option<Vec<&str>> {
    match &expr.expr {
        Expr::Ident(name) => Some(vec![name.strip_prefix('.').unwrap_or(name)]),
        Expr::Select(select) if !select.test => {
            let mut segments = qualified_name(&select.operand)?;
            segments.push(&select.field);
            Some(segments)
        }
        _ => None,
    }
}

/// What [`walk`] collects: the functions called and the namespaces of qualified calls.
#[derive(Default)]
struct Calls<'e> {
    functions: BTreeSet<&'e str>,
    namespaces: BTreeSet<&'e str>,
    /// `ns.f` of a call `ns.f(x)` that names no function, by `ns`: reported as an unknown
    /// function rather than `ns` as an unknown variable.
    unresolved: BTreeMap<&'e str, String>,
}

/// Collects the functions `expr` calls, resolving `ns.f(x)` to a registered `ns.f` the way the
/// interpreter does (recording `ns` as a namespace), and `x.f()` to the member function `f`.
fn walk<'e>(env: &Env, expr: &'e IdedExpr, calls: &mut Calls<'e>) {
    match &expr.expr {
        Expr::Call(call) => {
            let namespace = call.target.as_deref().and_then(|target| {
                let segments = qualified_name(target)?;
                let name = format!("{}.{}", segments.join("."), call.func_name);
                if env.function(&name).is_some() {
                    Some(segments[0])
                } else {
                    calls.unresolved.entry(segments[0]).or_insert(name);
                    None
                }
            });
            if let Some(root) = namespace {
                calls.namespaces.insert(root);
            } else {
                let name = &call.func_name;
                calls
                    .functions
                    .insert(name.strip_prefix('.').unwrap_or(name));
                if let Some(target) = &call.target {
                    walk(env, target, calls);
                }
            }
            for arg in &call.args {
                walk(env, arg, calls);
            }
        }
        Expr::Comprehension(c) => {
            for e in [
                &c.iter_range,
                &c.accu_init,
                &c.loop_cond,
                &c.loop_step,
                &c.result,
            ] {
                walk(env, e, calls);
            }
        }
        Expr::List(list) => {
            for e in &list.elements {
                walk(env, e, calls);
            }
        }
        Expr::Map(map) => {
            for entry in &map.entries {
                walk_entry(env, &entry.expr, calls);
            }
        }
        Expr::Struct(s) => {
            for entry in &s.entries {
                walk_entry(env, &entry.expr, calls);
            }
        }
        Expr::Select(select) => walk(env, &select.operand, calls),
        Expr::Unspecified | Expr::Ident(_) | Expr::Literal(_) => {}
    }
}

fn walk_entry<'e>(env: &Env, entry: &'e EntryExpr, calls: &mut Calls<'e>) {
    match entry {
        EntryExpr::StructField(field) => walk(env, &field.value, calls),
        EntryExpr::MapEntry(entry) => {
            walk(env, &entry.key, calls);
            walk(env, &entry.value, calls);
        }
    }
}

/// The variables of one change, each built on first lookup and kept for the evaluation, and
/// `out`, when there is an output.
struct Resolver<'a> {
    change: &'a Change,
    cache: [OnceLock<Box<dyn Val + 'a>>; VARIABLES.len()],
    /// The output and which keys of `out` to build.
    out: Option<(&'a Change, Reads)>,
    out_cache: OnceLock<Box<dyn Val + 'a>>,
}

impl<'a> Resolver<'a> {
    fn new(change: &'a Change) -> Self {
        Resolver {
            change,
            cache: Default::default(),
            out: None,
            out_cache: OnceLock::new(),
        }
    }

    /// `change` as read, and `output` as `out` with the `keys` an expression reads (none:
    /// `out` is never read).
    fn with_out(change: &'a Change, output: &'a Change, keys: Option<Reads>) -> Self {
        Resolver {
            out: keys.map(|keys| (output, keys)),
            ..Resolver::new(change)
        }
    }

    /// `out`: a map of the output's variables, with the delivered column names.
    fn build_out(output: &'a Change, keys: Reads) -> Box<dyn Val + 'a> {
        let variables = Resolver::new(output);
        let map: std::collections::HashMap<_, _> = VARIABLES
            .iter()
            .enumerate()
            .filter(|&(i, _)| keys[i])
            .map(|(i, name)| (CelMapKey::from(*name), variables.build(i)))
            .collect();
        Box::new(CelMap::from(map))
    }

    /// Column names, when the schema is known (R7: version 0 means unknown).
    fn columns(&self) -> Option<&'a [walle_core::schema::Column]> {
        let c = self.change;
        c.schema
            .as_deref()
            .filter(|_| c.schema_version != 0)
            .map(|s| s.columns.as_slice())
    }

    fn build(&self, index: usize) -> Box<dyn Val + 'a> {
        let c = self.change;
        match VARIABLES[index] {
            "op" => Box::new(CelString::from(op_name(c.op))),
            "source" => Box::new(CelString::from(c.source_id.0.as_str())),
            "schema" => Box::new(CelString::from(c.namespace.as_str())),
            "table" => Box::new(CelString::from(c.table.as_str())),
            "key" => {
                let mut names: Vec<(u16, &'a str)> = self
                    .columns()
                    .unwrap_or_default()
                    .iter()
                    .filter_map(|col| col.key_ordinal.map(|o| (o, col.name.as_str())))
                    .collect();
                names.sort_by_key(|(o, _)| *o);
                let names: Vec<&'a str> = names.into_iter().map(|(_, n)| n).collect();
                row(&c.key.0, &names)
            }
            "before" | "after" => {
                let r = if VARIABLES[index] == "before" {
                    &c.before
                } else {
                    &c.after
                };
                match r {
                    None => Box::new(CelNull),
                    Some(r) => {
                        let names: Vec<&'a str> = self
                            .columns()
                            .unwrap_or_default()
                            .iter()
                            .map(|col| col.name.as_str())
                            .collect();
                        row(&r.0, &names)
                    }
                }
            }
            "changed" => match &c.changed_cols {
                None => Box::new(CelNull),
                Some(cols) => {
                    let columns = self.columns().unwrap_or_default();
                    let names = cols
                        .iter()
                        .map(|&i| {
                            let i = usize::from(i);
                            let name: Box<dyn Val + 'a> = match columns.get(i) {
                                Some(col) => Box::new(CelString::from(col.name.as_str())),
                                None => Box::new(CelString::from(positional_name(i))),
                            };
                            name
                        })
                        .collect::<Vec<_>>();
                    Box::new(CelList::from(names))
                }
            },
            "schema_version" => Box::new(CelInt::from(i64::from(c.schema_version))),
            "txn" => match &c.txn {
                None => Box::new(CelNull),
                Some(txn) => {
                    let id: Box<dyn Val> = match i64::try_from(txn.id) {
                        Ok(id) => Box::new(CelInt::from(id)),
                        Err(_) => Box::new(CelUInt::from(txn.id)),
                    };
                    let entries: [(&'a str, Box<dyn Val + 'a>); 4] = [
                        ("id", id),
                        ("commit_time", timestamp(txn.commit_ts)),
                        ("seq", Box::new(CelInt::from(i64::from(txn.seq)))),
                        ("last", Box::new(CelBool::from(txn.last))),
                    ];
                    map(entries)
                }
            },
            // No enrichment matched the change's table: an empty map.
            "enriched" => {
                let map: std::collections::HashMap<_, _> = c
                    .enriched
                    .iter()
                    .flat_map(|e| e.iter())
                    .map(|(name, row)| {
                        let row: Box<dyn Val + 'a> = match row {
                            Some(row) => json(row),
                            None => Box::new(CelNull),
                        };
                        (CelMapKey::from(name.as_str()), row)
                    })
                    .collect();
                Box::new(CelMap::from(map))
            }
            "origin" => match &c.origin {
                Origin::Stream => map([("kind", Box::new(CelString::from("stream")) as _)]),
                Origin::Backfill { backfill_id, .. } => map([
                    ("kind", Box::new(CelString::from("backfill")) as _),
                    (
                        "backfill_id",
                        Box::new(CelString::from(backfill_id.as_str())) as _,
                    ),
                ]),
            },
            other => unreachable!("{other} is in VARIABLES"),
        }
    }
}

impl VariableResolver for Resolver<'_> {
    fn resolve<'b>(&'b self, variable: &str) -> Option<CowVal<'b, 'b>> {
        if variable == OUT {
            let (output, keys) = self.out?;
            let value = self
                .out_cache
                .get_or_init(|| Resolver::build_out(output, keys));
            return Some(CowVal::Borrowed(value.as_ref()));
        }
        let index = VARIABLES.iter().position(|v| *v == variable)?;
        let value = self.cache[index].get_or_init(|| self.build(index));
        Some(CowVal::Borrowed(value.as_ref()))
    }
}

fn op_name(op: Op) -> &'static str {
    match op {
        Op::Insert => "insert",
        Op::Update => "update",
        Op::Delete => "delete",
        Op::Truncate => "truncate",
        Op::Message => "message",
        Op::Read => "read",
    }
}

fn map<'a, const N: usize>(entries: [(&'a str, Box<dyn Val + 'a>); N]) -> Box<dyn Val + 'a> {
    let map: std::collections::HashMap<_, _> = entries
        .into_iter()
        .map(|(k, v)| (CelMapKey::from(k), v))
        .collect();
    Box::new(CelMap::from(map))
}

/// A row as a map: `names[i]`, or the positional name, keys `values[i]`.
fn row<'a>(values: &'a [Value], names: &[&'a str]) -> Box<dyn Val + 'a> {
    let map: std::collections::HashMap<_, _> = values
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let key = match names.get(i) {
                Some(name) => CelMapKey::from(*name),
                None => CelMapKey::from(positional_name(i)),
            };
            (key, to_val(v))
        })
        .collect();
    Box::new(CelMap::from(map))
}

const INFINITY: &str = "infinity";
const NEG_INFINITY: &str = "-infinity";

fn utc() -> FixedOffset {
    FixedOffset::east_opt(0).expect("zero offset is valid")
}

/// The infinity string of `positive`'s sign.
fn infinity<'a>(positive: bool) -> Box<dyn Val + 'a> {
    Box::new(CelString::from(if positive {
        INFINITY
    } else {
        NEG_INFINITY
    }))
}

/// Microseconds since the epoch as a timestamp. Beyond chrono's range it is the infinity string
/// of its sign, as Postgres ±infinity is: never null, never a panic.
fn timestamp<'a>(micros: i64) -> Box<dyn Val + 'a> {
    match DateTime::from_timestamp_micros(micros) {
        Some(t) => Box::new(CelTimestamp::from(t.with_timezone(&utc()))),
        None => infinity(micros >= 0),
    }
}

fn infinite_or<'a>(
    v: i64,
    max: i64,
    min: i64,
    finite: impl FnOnce(i64) -> Box<dyn Val + 'a>,
) -> Box<dyn Val + 'a> {
    if v == max {
        Box::new(CelString::from(INFINITY))
    } else if v == min {
        Box::new(CelString::from(NEG_INFINITY))
    } else {
        finite(v)
    }
}

/// `walle_core::Value` → CEL, borrowing text and bytes from `value` (see the value-mapping
/// table in the plan and the docs' routing page).
fn to_val(value: &Value) -> Box<dyn Val + '_> {
    match value {
        Value::Null => Box::new(CelNull),
        Value::Bool(b) => Box::new(CelBool::from(*b)),
        Value::Int(i) => Box::new(CelInt::from(*i)),
        Value::Float(f) => Box::new(CelDouble::from(*f)),
        Value::Decimal(d) => Box::new(CelString::from(d.as_str())),
        Value::Text(t) => Box::new(CelString::from(t.as_str())),
        Value::Bytes(b) => Box::new(CelBytes::from(&b[..])),
        Value::Json(j) => json(j),
        Value::Timestamp(t) | Value::TimestampTz(t) => {
            infinite_or(*t, i64::MAX, i64::MIN, timestamp)
        }
        Value::Date(d) => infinite_or(
            i64::from(*d),
            i64::from(i32::MAX),
            i64::from(i32::MIN),
            |d| match d.checked_mul(86_400_000_000) {
                Some(micros) => timestamp(micros),
                None => infinity(d >= 0),
            },
        ),
        Value::Time(t) => Box::new(CelDuration::from(chrono::Duration::microseconds(*t))),
        Value::TimeTz {
            micros,
            offset_secs,
        } => Box::new(CelString::from(time_tz(*micros, *offset_secs))),
        Value::Uuid(u) => Box::new(CelString::from(uuid(u))),
        Value::Array(items) => {
            Box::new(CelList::from(items.iter().map(to_val).collect::<Vec<_>>()))
        }
    }
}

fn json(j: &serde_json::Value) -> Box<dyn Val + '_> {
    use serde_json::Value as J;
    match j {
        J::Null => Box::new(CelNull),
        J::Bool(b) => Box::new(CelBool::from(*b)),
        J::Number(n) => match n.as_i64() {
            Some(i) => Box::new(CelInt::from(i)),
            None => {
                let f = n.as_f64().unwrap_or(f64::NAN);
                // An integral number that fits i64 is an int, however it was written (`2.0`).
                if f.fract() == 0.0 && f >= -(2f64.powi(63)) && f < 2f64.powi(63) {
                    #[allow(clippy::cast_possible_truncation)]
                    Box::new(CelInt::from(f as i64))
                } else {
                    Box::new(CelDouble::from(f))
                }
            }
        },
        J::String(s) => Box::new(CelString::from(s.as_str())),
        J::Array(items) => Box::new(CelList::from(items.iter().map(json).collect::<Vec<_>>())),
        J::Object(entries) => {
            let map: std::collections::HashMap<_, _> = entries
                .iter()
                .map(|(k, v)| (CelMapKey::from(k.as_str()), json(v)))
                .collect();
            Box::new(CelMap::from(map))
        }
    }
}

/// `HH:MM:SS.ffffff+hh:mm`.
pub(crate) fn time_tz(micros: i64, offset_secs: i32) -> String {
    let (secs, frac) = (micros.div_euclid(1_000_000), micros.rem_euclid(1_000_000));
    let sign = if offset_secs < 0 { '-' } else { '+' };
    let off = offset_secs.unsigned_abs();
    format!(
        "{:02}:{:02}:{:02}.{frac:06}{sign}{:02}:{:02}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60,
        off / 3600,
        off / 60 % 60
    )
}

/// Hyphenated lowercase hex.
pub(crate) fn uuid(u: &[u8; 16]) -> String {
    let hex = walle_core::payload::hex(u);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// `to_val` as an owned [`::cel::Value`], for tests.
#[cfg(test)]
pub(crate) fn to_cel(value: &Value) -> ::cel::Value {
    ::cel::Value::try_from(to_val(value).as_ref()).expect("every mapped value has a Value form")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use bytes::Bytes;
    use chrono::{DateTime, FixedOffset, TimeZone};
    use serde_json::json;
    use walle_core::schema::{Column, TableSchema};
    use walle_core::{
        Change, Op, Origin, Position, Route, RouteField, RouteKind, RouteValue, Row, SourceId, Txn,
        Value,
    };

    use super::{env, eval_message, to_cel};
    use crate::{
        ColumnRule, CompileError, ExplodeSpec, FilterReason, MaskSpec, Outputs, Stage, Transform,
        TransformConfig, TransformError, Verdict,
    };

    const KAFKA: &[RouteField] = &[
        RouteField {
            name: "topic",
            kind: RouteKind::Text,
        },
        RouteField {
            name: "headers",
            kind: RouteKind::Map,
        },
    ];

    const KNOWN: &str = "known: op, source, schema, table, key, before, after, changed, \
                         schema_version, txn, origin, enriched";

    fn users_schema() -> Arc<TableSchema> {
        let col = |name: &str, key: Option<u16>| Column {
            name: name.into(),
            type_name: "text".into(),
            nullable: key.is_none(),
            key_ordinal: key,
            source: json!({}),
        };
        Arc::new(TableSchema {
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "users".into(),
            version: 1,
            columns: vec![
                col("id", Some(1)),
                col("status", None),
                col("email", None),
                col("age", None),
                col("tags", None),
            ],
            first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
            last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        })
    }

    fn user_row(status: &str) -> Row {
        Row(vec![
            Value::Int(1),
            Value::Text(status.into()),
            Value::Text("a@example.com".into()),
            Value::Int(30),
            Value::Array(vec![Value::Text("a".into()), Value::Text("b".into())]),
        ])
    }

    /// public.users(id key, status, email, age, tags) at version 1.
    fn users(op: Op, after: Option<Row>) -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "users".into(),
            op,
            key: Row(vec![Value::Int(1)]),
            before: (op != Op::Insert).then(|| user_row("old")),
            after,
            changed_cols: Some(vec![1, 3]),
            schema_version: 1,
            position: Position::from_bytes(Bytes::from_static(b"\x01")),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema: Some(users_schema()),
            trace: None,
            route: None,
        }
    }

    fn insert(status: &str) -> Change {
        users(Op::Insert, Some(user_row(status)))
    }

    fn filter(expr: &str) -> Result<Transform, CompileError> {
        let cfg = TransformConfig {
            filter: Some(expr.into()),
            ..Default::default()
        };
        Transform::compile(&cfg, KAFKA)
    }

    fn route(fields: &[(&str, &str)]) -> Result<Transform, CompileError> {
        let cfg = TransformConfig {
            route: fields
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        };
        Transform::compile(&cfg, KAFKA)
    }

    fn run(t: Transform, change: Change) -> Verdict {
        Arc::new(t).runner().apply(change)
    }

    fn delivered(v: Verdict) -> Change {
        match v {
            Verdict::Deliver(Outputs::One(c)) => c,
            other => panic!("expected Deliver, got {other:?}"),
        }
    }

    fn failed(v: Verdict) -> TransformError {
        match v {
            Verdict::Failed(e) => e,
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    /// Whether `expr` delivers `change`.
    fn passes(expr: &str, change: Change) -> bool {
        match run(filter(expr).unwrap(), change) {
            Verdict::Deliver(_) => true,
            Verdict::Filtered(FilterReason::Filter) => false,
            other => panic!("{expr}: expected Deliver or Filtered, got {other:?}"),
        }
    }

    #[test]
    fn filter_on_after_column() {
        let expr = "after.status == 'active'";
        assert!(passes(expr, insert("active")));
        assert!(!passes(expr, insert("draft")));
        assert!(!filter(expr).unwrap().is_identity());
    }

    #[test]
    fn delete_after_access_fails_but_short_circuit_works() {
        let delete = || users(Op::Delete, None);
        let err = failed(run(filter("after.status == 'active'").unwrap(), delete()));
        assert_eq!(err.stage, Stage::Filter);
        assert!(!err.message.is_empty());
        assert!(passes(
            "op == 'delete' || after.status != 'draft'",
            delete()
        ));
        assert!(passes("after == null && before.status == 'old'", delete()));
        assert!(passes(
            "op == 'delete' || after.status != 'draft'",
            insert("x")
        ));
    }

    #[test]
    fn has_macro_on_missing_column() {
        assert!(!passes("has(after.nope)", insert("active")));
        assert!(passes("has(after.status)", insert("active")));
    }

    #[test]
    fn exists_macro_variable_is_not_unknown() {
        let expr = "after.tags.exists(t, t == 'a')";
        assert!(passes(expr, insert("active")));
        assert!(!passes("after.tags.all(t, t == 'a')", insert("active")));
        assert!(passes("cel.bind(s, after.status, s == 'x')", insert("x")));
        assert!(passes(
            "after.tags.map(t, t + '!').exists_one(t, t == 'b!')",
            insert("x")
        ));
    }

    #[test]
    fn operators_are_not_unknown_functions() {
        let expr = "!(op in ['update', 'delete']) && -schema_version < 0 \
                    && (1 + 2 * 3 - 4 / 2 % 3) == 5 && after['age'] >= 18 && after.age <= 99 \
                    && after.age > 1 && after.age < 100 && after.status != 'x' \
                    && (true ? true : false) || false";
        assert!(passes(expr, insert("active")));
    }

    #[test]
    fn stdlib_and_extension_functions_are_known() {
        let expr = "size(table) == 5 && table.startsWith('u') && table.matches('^us') \
                    && table.lowerAscii() == 'users' && table.upperAscii() == 'USERS' \
                    && math.greatest(1, 2) == 2 && base64.encode(b'a') == 'YQ==' \
                    && type(schema_version) == int && string(after.age) == '30' \
                    && double('1.5') == 1.5 && sets.contains([1, 2], [1]) \
                    && after.tags.join(',') == 'a,b' && lists.range(2) == [0, 1]";
        assert!(passes(expr, insert("active")));
    }

    #[test]
    fn unknown_variable_is_compile_error() {
        let err = filter("foo == 1 && op == 'insert'").unwrap_err();
        assert_eq!(err.field, "filter");
        assert_eq!(err.message, format!("unknown variable foo ({KNOWN})"));
        let err = route(&[("topic", "'t.' + tabel")]).unwrap_err();
        assert_eq!(err.field, "route.topic");
        assert_eq!(err.message, format!("unknown variable tabel ({KNOWN})"));
        // A comprehension variable is not visible outside it.
        let err = filter("after.tags.exists(t, t == 'a') && t == 'a'").unwrap_err();
        assert_eq!(err.message, format!("unknown variable t ({KNOWN})"));
    }

    #[test]
    fn unknown_function_is_compile_error() {
        let err = filter("nope(op)").unwrap_err();
        assert_eq!(err.field, "filter");
        assert_eq!(err.message, "unknown function nope");
        let err = filter("table.shout() == 'USERS'").unwrap_err();
        assert_eq!(err.message, "unknown function shout");
        let err = filter("math.nope(1) == 1").unwrap_err();
        assert_eq!(err.message, "unknown function math.nope");
    }

    #[test]
    fn syntax_error_names_field_and_expression() {
        let err = filter("op ==").unwrap_err();
        assert_eq!(err.field, "filter");
        assert!(err.message.starts_with("`op ==`: "), "{}", err.message);
        assert!(err.message.len() > "`op ==`: ".len(), "{}", err.message);
        let err = route(&[("topic", "'a' +")]).unwrap_err();
        assert_eq!(err.field, "route.topic");
        assert!(err.message.starts_with("`'a' +`: "), "{}", err.message);
        // Quoted as written: no escaping of `"` or `\`.
        let err = filter(r#"table == "a\"#).unwrap_err();
        assert!(
            err.message.starts_with(r#"`table == "a\`: "#),
            "{}",
            err.message
        );
    }

    #[test]
    fn namespace_is_reserved_and_points_to_schema() {
        let err = filter("namespace == 'public'").unwrap_err();
        assert_eq!(err.field, "filter");
        assert!(
            err.message.starts_with(
                "`namespace == 'public'`: `namespace` is a reserved word in CEL; write \
                 `schema` for the change's namespace"
            ),
            "{}",
            err.message
        );
        assert!(passes("schema == 'public'", insert("x")));
    }

    #[test]
    fn non_bool_filter_fails_at_eval() {
        let err = failed(run(filter("table").unwrap(), insert("x")));
        assert_eq!(
            err,
            TransformError {
                stage: Stage::Filter,
                message: "filter returned string, not bool".into()
            }
        );
        let err = failed(run(filter("null").unwrap(), insert("x")));
        assert_eq!(err.message, "filter returned null, not bool");
    }

    #[test]
    fn txn_commit_time_is_timestamp() {
        let mut c = insert("x");
        // 2021-01-01T00:00:00Z
        c.txn = Some(Txn {
            id: 7,
            commit_ts: 1_609_459_200_000_000,
            seq: 2,
            last: true,
        });
        let expr = "txn.commit_time > timestamp('2020-01-01T00:00:00Z') \
                    && txn.commit_time == timestamp('2021-01-01T00:00:00Z') \
                    && txn.id == 7 && txn.seq == 2 && txn.last";
        assert!(passes(expr, c.clone()));
        assert!(!passes(
            "txn.commit_time < timestamp('2020-01-01T00:00:00Z')",
            c
        ));
        assert!(passes("txn == null", insert("x")));
    }

    fn ts(micros: i64) -> ::cel::Value {
        let utc = FixedOffset::east_opt(0).unwrap();
        ::cel::Value::Timestamp(utc.timestamp_micros(micros).unwrap())
    }

    fn s(v: &str) -> ::cel::Value {
        ::cel::Value::String(Arc::new(v.to_owned()))
    }

    #[test]
    fn value_mapping() {
        use ::cel::Value as C;
        assert_eq!(to_cel(&Value::Null), C::Null);
        assert_eq!(to_cel(&Value::Bool(true)), C::Bool(true));
        assert_eq!(to_cel(&Value::Int(-3)), C::Int(-3));
        assert_eq!(to_cel(&Value::Float(1.5)), C::Float(1.5));
        assert_eq!(to_cel(&Value::Decimal("12.50".into())), s("12.50"));
        assert_eq!(to_cel(&Value::Text("hi".into())), s("hi"));
        assert_eq!(
            to_cel(&Value::Bytes(Bytes::from_static(b"\x00\xff"))),
            C::Bytes(Arc::new(vec![0, 255]))
        );
        let json = to_cel(&Value::Json(
            json!({"n": 3, "f": 1.5, "big": 18446744073709551615u64, "s": "x", "b": false, "z": null, "l": [1]}),
        ));
        let C::Map(map) = json else {
            panic!("json object is a map: {json:?}")
        };
        let get = |k: &str| map.map.get(&::cel::objects::Key::from(k)).cloned().unwrap();
        assert_eq!(get("n"), C::Int(3));
        assert_eq!(get("f"), C::Float(1.5));
        assert_eq!(get("big"), C::Float(18446744073709551615u64 as f64));
        assert_eq!(get("s"), s("x"));
        assert_eq!(get("b"), C::Bool(false));
        assert_eq!(get("z"), C::Null);
        assert_eq!(get("l"), C::List(Arc::new(vec![C::Int(1)])));
        assert_eq!(to_cel(&Value::Json(json!(2.0))), C::Int(2));
        assert_eq!(to_cel(&Value::Json(json!(-7))), C::Int(-7));
        assert_eq!(to_cel(&Value::Timestamp(1_000_001)), ts(1_000_001));
        assert_eq!(to_cel(&Value::TimestampTz(-5)), ts(-5));
        assert_eq!(to_cel(&Value::Timestamp(i64::MAX)), s("infinity"));
        assert_eq!(to_cel(&Value::TimestampTz(i64::MIN)), s("-infinity"));
        assert_eq!(to_cel(&Value::Date(1)), ts(86_400_000_000));
        assert_eq!(to_cel(&Value::Date(i32::MAX)), s("infinity"));
        assert_eq!(to_cel(&Value::Date(i32::MIN)), s("-infinity"));
        assert_eq!(
            to_cel(&Value::Time(3_723_000_004)),
            C::Duration(chrono::Duration::microseconds(3_723_000_004))
        );
        assert_eq!(
            to_cel(&Value::TimeTz {
                micros: 3_723_000_004,
                offset_secs: 2 * 3600,
            }),
            s("01:02:03.000004+02:00")
        );
        assert_eq!(
            to_cel(&Value::TimeTz {
                micros: 0,
                offset_secs: -(5 * 3600 + 30 * 60),
            }),
            s("00:00:00.000000-05:30")
        );
        let mut uuid = [0u8; 16];
        uuid[0] = 0xAB;
        uuid[15] = 0x01;
        assert_eq!(
            to_cel(&Value::Uuid(uuid)),
            s("ab000000-0000-0000-0000-000000000001")
        );
        assert_eq!(
            to_cel(&Value::Array(vec![Value::Int(1), Value::Null])),
            C::List(Arc::new(vec![C::Int(1), C::Null]))
        );
    }

    #[test]
    fn out_of_range_times_are_infinity_strings() {
        let max = DateTime::<chrono::Utc>::MAX_UTC.timestamp_micros();
        let min = DateTime::<chrono::Utc>::MIN_UTC.timestamp_micros();
        assert_eq!(to_cel(&Value::Timestamp(max)), ts(max));
        assert_eq!(to_cel(&Value::TimestampTz(min)), ts(min));
        for (v, want) in [
            (Value::Timestamp(max + 1), "infinity"),
            (Value::Timestamp(min - 1), "-infinity"),
            (Value::TimestampTz(max + 1), "infinity"),
            (Value::TimestampTz(min - 1), "-infinity"),
            // Overflows i64 microseconds.
            (Value::Date(i32::MAX - 1), "infinity"),
            (Value::Date(i32::MIN + 1), "-infinity"),
            // Fits i64 microseconds, beyond chrono.
            (Value::Date(100_000_000), "infinity"),
            (Value::Date(-100_000_000), "-infinity"),
        ] {
            assert_eq!(to_cel(&v), s(want), "{v:?}");
        }
        let mut c = insert("x");
        c.after.as_mut().unwrap().0[1] = Value::Date(i32::MAX - 1);
        assert!(passes(
            "after.status != null && after.status == 'infinity'",
            c
        ));
    }

    #[test]
    fn unusual_values_compare_as_documented() {
        let mut c = insert("x");
        c.after = Some(Row(vec![
            Value::Int(1),
            Value::Decimal("10.25".into()),
            Value::TimestampTz(i64::MAX),
            Value::Json(json!({"n": 5})),
            Value::Bytes(Bytes::from_static(b"ab")),
        ]));
        let expr = "double(after.status) > 10.0 && after.email == 'infinity' \
                    && after.age.n == 5 && after.tags == b'ab'";
        assert!(passes(expr, c.clone()));
        // A timestamp compared to an infinity string fails cleanly, it does not panic.
        let err = failed(run(
            filter("after.email > timestamp('2020-01-01T00:00:00Z')").unwrap(),
            c,
        ));
        assert_eq!(err.stage, Stage::Filter);
    }

    #[test]
    fn positional_names_when_schema_unknown() {
        let mut c = insert("x");
        c.schema = None;
        c.schema_version = 0;
        assert!(passes("after['2'] == 'x' && key['1'] == 1", c.clone()));
        assert!(passes("changed == ['2', '4']", c.clone()));
        assert!(!passes("has(after.status)", c));
    }

    #[test]
    fn key_and_changed_use_schema_names() {
        let c = users(Op::Update, Some(user_row("new")));
        assert!(passes(
            "key == {'id': 1} && changed == ['status', 'age'] && before.status == 'old' \
             && after.status == 'new' && schema_version == 1 && source == 'src' \
             && schema == 'public' && table == 'users' && op == 'update' \
             && origin == {'kind': 'stream'}",
            c
        ));
        let mut c = users(Op::Truncate, None);
        c.before = None;
        c.changed_cols = None;
        assert!(passes(
            "before == null && after == null && changed == null",
            c
        ));
    }

    #[test]
    fn read_op_and_backfill_origin() {
        let mut c = users(Op::Read, Some(user_row("x")));
        c.origin = Origin::Backfill {
            backfill_id: "bf-1".into(),
            pipelines: None,
        };
        let expr = "op == 'read' && origin.backfill_id == 'bf-1' && origin.kind == 'backfill'";
        assert!(passes(expr, c));
        assert!(!passes(expr, insert("x")));
    }

    fn routed(change: &Change) -> BTreeMap<String, RouteValue> {
        change.route.as_deref().expect("routed").0.clone()
    }

    #[test]
    fn route_topic_and_headers() {
        let t = route(&[
            ("topic", "'cdc.' + schema + '.' + table"),
            ("headers", "{'tenant': string(after.age), 'op': op}"),
        ])
        .unwrap();
        assert!(!t.is_identity());
        let out = delivered(run(t, insert("x")));
        assert_eq!(
            out.route.as_deref(),
            Some(&Route(
                [
                    (
                        "topic".to_owned(),
                        RouteValue::Text("cdc.public.users".into())
                    ),
                    (
                        "headers".to_owned(),
                        RouteValue::Map(
                            [
                                ("tenant".to_owned(), "30".to_owned()),
                                ("op".to_owned(), "insert".to_owned())
                            ]
                            .into()
                        )
                    ),
                ]
                .into()
            ))
        );
    }

    #[test]
    fn route_null_leaves_field_unset() {
        let t = route(&[
            ("topic", "op == 'insert' ? null : 'deletes'"),
            ("headers", "{'a': 'b'}"),
        ])
        .unwrap();
        let out = delivered(run(t, insert("x")));
        assert_eq!(
            routed(&out),
            [(
                "headers".to_owned(),
                RouteValue::Map([("a".to_owned(), "b".to_owned())].into())
            )]
            .into()
        );
        let t = route(&[("topic", "null"), ("headers", "null")]).unwrap();
        assert_eq!(delivered(run(t, insert("x"))).route, None);
    }

    #[test]
    fn route_wrong_type_fails() {
        let err = failed(run(route(&[("topic", "1")]).unwrap(), insert("x")));
        assert_eq!(err.stage, Stage::Route);
        assert_eq!(err.message, "topic returned int, not string");
        let err = failed(run(route(&[("headers", "'x'")]).unwrap(), insert("x")));
        assert_eq!(err.stage, Stage::Route);
        assert_eq!(err.message, "headers returned string, not map");
        let err = failed(run(route(&[("headers", "{'a': 1}")]).unwrap(), insert("x")));
        assert_eq!(err.message, "headers: a value is int, not string");
        let err = failed(run(route(&[("headers", "{1: 'a'}")]).unwrap(), insert("x")));
        assert_eq!(err.message, "headers has a int key, not string");
        let err = failed(run(route(&[("topic", "after.nope")]).unwrap(), insert("x")));
        assert_eq!(err.stage, Stage::Route);
        assert!(err.message.starts_with("topic: "), "{}", err.message);
    }

    #[test]
    fn route_unknown_field_is_compile_error() {
        let err = route(&[("path", "'/x'")]).unwrap_err();
        assert_eq!(
            err,
            CompileError {
                field: "route.path".into(),
                message: "sink does not route by path (it routes by: topic, headers)".into()
            }
        );
        let cfg = TransformConfig {
            route: [("topic".to_string(), "'x'".to_string())].into(),
            ..Default::default()
        };
        let err = Transform::compile(&cfg, &[]).unwrap_err();
        assert_eq!(err.field, "route.topic");
        assert_eq!(err.message, "this sink takes no route fields");
    }

    #[test]
    fn filter_sees_source_names_before_projection() {
        let cfg = TransformConfig {
            filter: Some("after.status == 'active' && after.email.endsWith('@example.com')".into()),
            columns: vec![ColumnRule {
                tables: vec!["public.users".into()],
                include: None,
                exclude: vec!["status".into()],
                rename: [("email".to_string(), "email_address".to_string())].into(),
                ..Default::default()
            }],
            route: [(
                "topic".to_string(),
                "after.status + '.' + after.email".to_string(),
            )]
            .into(),
            ..Default::default()
        };
        let t = Transform::compile(&cfg, KAFKA).unwrap();
        let out = delivered(run(t, insert("active")));
        let names: Vec<_> = out
            .schema
            .as_ref()
            .unwrap()
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, ["id", "email_address", "age", "tags"]);
        assert_eq!(
            out.route.unwrap().text("topic"),
            Some("active.a@example.com")
        );
        let t = Transform::compile(&cfg, KAFKA).unwrap();
        assert_eq!(
            run(t, insert("draft")),
            Verdict::Filtered(FilterReason::Filter)
        );
    }

    #[test]
    fn route_may_split_keys_when_a_route_reads_other_variables() {
        assert!(
            !route(&[("topic", "schema + table + source")])
                .unwrap()
                .route_may_split_keys()
        );
        assert!(
            !route(&[("topic", "'/' + table")])
                .unwrap()
                .route_may_split_keys()
        );
        assert!(
            !route(&[("topic", "string(key.id)")])
                .unwrap()
                .route_may_split_keys()
        );
        assert!(
            route(&[("topic", "schema + op")])
                .unwrap()
                .route_may_split_keys()
        );
        assert!(!filter("after.x == 1").unwrap().route_may_split_keys());
        assert!(!Transform::identity().route_may_split_keys());
        for expr in [
            "after.status",
            "before.status",
            "string(changed[0])",
            "op",
            "origin",
            "string(txn)",
        ] {
            assert!(
                route(&[("topic", expr)]).unwrap().route_may_split_keys(),
                "{expr}"
            );
        }
        assert!(
            route(&[("topic", "table"), ("headers", "{'a': string(after.age)}")])
                .unwrap()
                .route_may_split_keys()
        );
    }

    /// A `${NAME}` is interpolated into the expression text before it is compiled, so a value
    /// the expression holds may be a secret: an evaluation error names types only, never a
    /// value, a key or the expression (data values are kept out the same way).
    #[test]
    fn eval_errors_never_quote_a_value() {
        const SECRET: &str = "tok-SECRET-123"; // gitleaks:allow
        let route_cases = [
            (
                ("topic", "'Bearer tok-SECRET-123' + after.age"),
                "topic: cel: unsupported operator add (string, int)",
            ),
            (
                (
                    "headers",
                    "{'authorization': 'Bearer tok-SECRET-123' + after.age}",
                ),
                "headers: cel: unsupported operator add (string, int)",
            ),
            (
                ("headers", "{'tok-SECRET-123': after.age}"),
                "headers: a value is int, not string",
            ),
            (
                ("topic", "{'a': 'b'}['tok-SECRET-123']"),
                "topic: cel: no such key",
            ),
        ];
        for ((field, expr), want) in route_cases {
            let err = failed(run(route(&[(field, expr)]).unwrap(), insert("x")));
            assert_eq!(err.stage, Stage::Route, "{expr}");
            assert!(!err.message.contains(SECRET), "{expr}: {}", err.message);
            assert!(!err.to_string().contains(SECRET), "{expr}: {err}");
            assert_eq!(err.message, want, "{expr}");
        }
        let filter_cases = [
            (
                "'tok-SECRET-123' + after.age == 'x'",
                "cel: unsupported operator add (string, int)",
            ),
            ("after.age / 0 == 1", "cel: division by zero"),
            ("int('tok-SECRET-123') == 1", "cel: function int failed"),
            ("after.tok_SECRET_123 == 1", "cel: no such key"),
            // A data value (`email`) is kept out the same way.
            (
                "after.email - 1 == 0",
                "cel: unsupported operator sub (string, int)",
            ),
        ];
        for (expr, want) in filter_cases {
            let err = failed(run(filter(expr).unwrap(), insert("x")));
            assert_eq!(err.stage, Stage::Filter, "{expr}");
            for leak in [SECRET, "tok_SECRET_123", "a@example.com"] {
                assert!(!err.message.contains(leak), "{expr}: {}", err.message);
            }
            assert_eq!(err.message, want, "{expr}");
        }
    }

    /// Each `cel` evaluation error maps to a fixed message naming types only; every value, key,
    /// function message and unregistered name below holds "SECRET".
    #[test]
    #[allow(deprecated)]
    fn eval_messages_name_types_only() {
        use ::cel::ExecutionError as E;
        use ::cel::Value as C;
        let s = || C::String(Arc::new("tok-SECRET-123".to_owned()));
        let key = || Arc::new("tok-SECRET-123".to_owned());
        let cases = [
            (
                E::UnsupportedBinaryOperator("add", s(), C::Int(5)),
                "cel: unsupported operator add (string, int)",
            ),
            (E::NoSuchKey(key()), "cel: no such key"),
            (E::UndeclaredReference(key()), "cel: undeclared reference"),
            (
                E::UnexpectedType {
                    got: "String(\"tok-SECRET-123\")".into(),
                    want: "int".into(),
                },
                "cel: type mismatch (got other, want int)",
            ),
            (
                E::UnexpectedType {
                    got: "string".into(),
                    want: "int for field SECRET in x".into(),
                },
                "cel: type mismatch (got string, want other)",
            ),
            (
                E::ValuesNotComparable(s(), C::Int(1)),
                "cel: values not comparable (string vs int)",
            ),
            (E::DivisionByZero(C::Int(7)), "cel: division by zero"),
            (E::RemainderByZero(C::Int(7)), "cel: remainder by zero"),
            (
                E::Overflow("mul", C::Int(i64::MAX), C::Int(2)),
                "cel: overflow in mul (int, int)",
            ),
            (E::IndexOutOfBounds(C::Int(9)), "cel: index out of bounds"),
            (E::DuplicateKey(s()), "cel: duplicate map key"),
            (
                E::UnsupportedIndex(s(), C::List(Arc::new(vec![]))),
                "cel: cannot index list with string",
            ),
            (
                E::UnsupportedKeyType(C::Float(1.5)),
                "cel: unsupported map key type (double)",
            ),
            (
                E::UnsupportedTargetType { target: s() },
                "cel: invalid argument type (string)",
            ),
            (
                E::NotSupportedAsMethod {
                    method: "SECRET".into(),
                    target: s(),
                },
                "cel: method not supported on string",
            ),
            (
                E::NotSupportedAsMethod {
                    method: "size".into(),
                    target: C::Int(1),
                },
                "cel: method size not supported on int",
            ),
            (
                E::FunctionError {
                    function: "int".into(),
                    message: "cannot parse tok-SECRET-123".into(),
                },
                "cel: function int failed",
            ),
            (
                E::FunctionError {
                    function: "SECRET".into(),
                    message: "SECRET".into(),
                },
                "cel: function failed",
            ),
            (
                E::no_such_overload("_+_", vec!["string".into(), "int".into()]),
                "cel: no matching overload for add (string, int)",
            ),
            (
                E::no_such_member_overload("SECRET", vec!["SECRET".into()]),
                "cel: no matching overload (other)",
            ),
            (
                E::InvalidArgumentCount {
                    expected: 1,
                    actual: 2,
                },
                "cel: invalid argument count (expected 1, got 2)",
            ),
            (
                E::UnsupportedUnaryOperator("neg", s()),
                "cel: unsupported operator neg (string)",
            ),
            (
                E::UnsupportedMapIndex(s()),
                "cel: unsupported map index (string)",
            ),
            (
                E::UnsupportedListIndex(s()),
                "cel: unsupported list index (string)",
            ),
            (
                E::MissingArgumentOrTarget,
                "cel: missing argument or target",
            ),
            (E::InternalError("SECRET".into()), "cel: internal error"),
            (E::Interrupted, "cel: evaluation interrupted"),
            (
                E::IterationBudgetExceeded { limit: 100 },
                "cel: iteration budget of 100 exceeded",
            ),
        ];
        let env = env();
        for (err, want) in cases {
            let got = eval_message(&env, &err);
            assert!(!got.contains("SECRET"), "{err:?}: {got}");
            assert_eq!(got, want, "{err:?}");
        }
    }

    /// `Debug` of a compiled transform names its parts, never the compiled programs: their
    /// literals can hold a value interpolated into the expression.
    #[test]
    fn debug_never_shows_the_compiled_program() {
        let cfg = TransformConfig {
            filter: Some("op != 'tok-SECRET-1'".into()),
            route: [(
                "headers".to_string(),
                "{'authorization': 'Bearer tok-SECRET-2'}".to_string(),
            )]
            .into(),
            ..Default::default()
        };
        let transform = Transform::compile(&cfg, KAFKA).unwrap();
        let debug = format!("{transform:?}");
        assert!(!debug.contains("SECRET"), "{debug}");
        assert!(debug.contains("headers"), "{debug}");
        let pretty = format!("{transform:#?}");
        assert!(!pretty.contains("SECRET"), "{pretty}");
    }

    /// public.orders(id key, total, email, items) at version 1.
    fn orders_schema() -> Arc<TableSchema> {
        let col = |name: &str, key: Option<u16>| Column {
            name: name.into(),
            type_name: "text".into(),
            nullable: key.is_none(),
            key_ordinal: key,
            source: json!({}),
        };
        Arc::new(TableSchema {
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "orders".into(),
            version: 1,
            columns: vec![
                col("id", Some(1)),
                col("total", None),
                col("email", None),
                col("items", None),
            ],
            first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
            last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        })
    }

    fn order_row(total: i64, items: serde_json::Value) -> Row {
        Row(vec![
            Value::Int(7),
            Value::Int(total),
            Value::Text("a@example.com".into()),
            Value::Json(items),
        ])
    }

    fn order(op: Op, after: Option<Row>) -> Change {
        Change {
            table: "orders".into(),
            key: Row(vec![Value::Int(7)]),
            before: (op != Op::Insert).then(|| order_row(1, json!([]))),
            after,
            changed_cols: None,
            schema: Some(orders_schema()),
            ..users(op, None)
        }
    }

    fn order_insert(total: i64, items: serde_json::Value) -> Change {
        order(Op::Insert, Some(order_row(total, items)))
    }

    fn with_rule(rule: ColumnRule, route: &[(&str, &str)]) -> Result<Transform, CompileError> {
        let cfg = TransformConfig {
            columns: vec![ColumnRule {
                tables: vec!["public.orders".into()],
                ..rule
            }],
            route: route
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        };
        Transform::compile(&cfg, KAFKA)
    }

    fn explode(expr: &str, column: &str) -> Option<ExplodeSpec> {
        Some(ExplodeSpec {
            expr: expr.into(),
            r#as: column.into(),
        })
    }

    fn all_outputs(v: Verdict) -> Vec<Change> {
        match v {
            Verdict::Deliver(outputs) => outputs.into_iter().collect(),
            other => panic!("expected Deliver, got {other:?}"),
        }
    }

    fn column_names(c: &Change) -> Vec<&str> {
        let schema = c.schema.as_ref().expect("schema");
        schema.columns.iter().map(|c| c.name.as_str()).collect()
    }

    #[test]
    fn drop_if_sees_out() {
        let rule = ColumnRule {
            compute: [("big".to_owned(), "after.total > 100".to_owned())].into(),
            drop_if: Some("!out.after.big".into()),
            ..Default::default()
        };
        let t = Arc::new(with_rule(rule, &[]).unwrap());
        assert_eq!(
            t.runner().apply(order_insert(50, json!([]))),
            Verdict::Filtered(FilterReason::DropIf)
        );
        let out = delivered(t.runner().apply(order_insert(150, json!([]))));
        assert_eq!(
            out.after.as_ref().unwrap().0.last(),
            Some(&Value::Bool(true))
        );
        assert_eq!(out.output_index, 0);
        assert_eq!(FilterReason::DropIf.as_str(), "drop_if");
        assert_eq!(FilterReason::ExplodeEmpty.as_str(), "explode_empty");

        // drop_if also reads the change as read (R2), and must return a bool.
        let rule = ColumnRule {
            exclude: vec!["total".into()],
            drop_if: Some("after.total < 100".into()),
            ..Default::default()
        };
        let t = Arc::new(with_rule(rule, &[]).unwrap());
        assert_eq!(
            t.runner().apply(order_insert(50, json!([]))),
            Verdict::Filtered(FilterReason::DropIf)
        );
        assert_eq!(
            column_names(&delivered(t.runner().apply(order_insert(150, json!([]))))),
            ["id", "email", "items"]
        );
        let rule = ColumnRule {
            drop_if: Some("out.after.total".into()),
            ..Default::default()
        };
        let err = failed(run(
            with_rule(rule, &[]).unwrap(),
            order_insert(1, json!([])),
        ));
        assert_eq!(err.stage, Stage::Compute);
        assert_eq!(err.message, "drop_if returned int, not bool");
        let rule = ColumnRule {
            drop_if: Some("out.after.nope".into()),
            ..Default::default()
        };
        let err = failed(run(
            with_rule(rule, &[]).unwrap(),
            order_insert(1, json!([])),
        ));
        assert_eq!(err.stage, Stage::Compute);
        assert_eq!(err.message, "drop_if: cel: no such key");
    }

    #[test]
    fn route_reads_out_and_keeps_r2() {
        let rule = || ColumnRule {
            rename: [("email".to_owned(), "mail".to_owned())].into(),
            ..Default::default()
        };
        let topic = |expr: &str| {
            run(
                with_rule(rule(), &[("topic", expr)]).unwrap(),
                order_insert(1, json!([])),
            )
        };
        assert_eq!(
            delivered(topic("after.email")).route.unwrap().text("topic"),
            Some("a@example.com")
        );
        assert_eq!(
            delivered(topic("out.after.mail"))
                .route
                .unwrap()
                .text("topic"),
            Some("a@example.com")
        );
        let err = failed(topic("out.after.email"));
        assert_eq!(err.stage, Stage::Route);
        assert_eq!(err.message, "topic: cel: no such key");
        // `out` read as a whole holds every key.
        assert_eq!(
            delivered(topic("out['after'].mail + string(size(out))"))
                .route
                .unwrap()
                .text("topic"),
            // Twelve keys: the eleven variables of plan 16a and `enriched`.
            Some("a@example.com12")
        );
        // The other variables of `out` are the output's.
        let out = delivered(topic(
            "out.op + '.' + out.schema + '.' + out.table + '.' + string(out.key.id) + '.' \
             + out.source + '.' + string(out.schema_version) + '.' + out.origin.kind \
             + '.' + string(out.txn == null) + '.' + string(out.changed == null) + '.' \
             + string(out.before == null)",
        ));
        assert_eq!(
            out.route.unwrap().text("topic"),
            Some("insert.public.orders.7.src.1.stream.true.true.true")
        );
        // Without a rule, `out` is the change as read.
        let t = route(&[("topic", "out.after.email + after.email")]).unwrap();
        assert_eq!(
            delivered(run(t, insert("x"))).route.unwrap().text("topic"),
            Some("a@example.coma@example.com")
        );
        assert!(
            route(&[("topic", "out.table")])
                .unwrap()
                .route_may_split_keys()
        );
    }

    #[test]
    fn explode_fans_out_in_order() {
        let rule = ColumnRule {
            explode: explode("after.items", "item"),
            ..Default::default()
        };
        let t = with_rule(rule, &[("topic", "'t-' + out.after.item.sku")]).unwrap();
        let input = order_insert(5, json!([{"sku": "a"}, {"sku": "b"}, {"sku": "c"}]));
        let verdict = run(t, input.clone());
        let Verdict::Deliver(outputs) = &verdict else {
            panic!("expected Deliver, got {verdict:?}");
        };
        assert_eq!(outputs.len(), 3);
        assert!(matches!(outputs, Outputs::Many(_)));
        let outputs = all_outputs(verdict);
        for (i, (out, sku)) in outputs.iter().zip(["a", "b", "c"]).enumerate() {
            assert_eq!(out.output_index, u32::try_from(i).unwrap());
            let after = &out.after.as_ref().unwrap().0;
            assert_eq!(after[..4], input.after.as_ref().unwrap().0[..]);
            assert_eq!(after[4], Value::Json(json!({"sku": sku})));
            assert_eq!(after.len(), 5);
            assert_eq!(column_names(out), ["id", "total", "email", "items", "item"]);
            assert_eq!(out.key, input.key);
            assert_eq!(out.group_key(), input.group_key());
            assert_eq!(out.before, input.before);
            assert_eq!(out.position, input.position);
            assert_eq!(
                out.route.as_deref().unwrap().text("topic"),
                Some(format!("t-{sku}").as_str())
            );
        }
    }

    #[test]
    fn explode_edge_cases() {
        let rule = |expr: &str, column: &str| ColumnRule {
            explode: explode(expr, column),
            ..Default::default()
        };
        // A delete has no `after`: one output, not fanned out.
        let t = with_rule(rule("after.items", "item"), &[]).unwrap();
        let verdict = run(t, order(Op::Delete, None));
        let Verdict::Deliver(Outputs::One(out)) = verdict else {
            panic!("expected one output, got {verdict:?}");
        };
        assert_eq!(out.output_index, 0);
        assert_eq!(out.after, None);
        assert_eq!(out.before.as_ref().unwrap().0.len(), 4);

        // Not a list.
        let t = with_rule(rule("after.total", "item"), &[]).unwrap();
        let err = failed(run(t, order_insert(5, json!([]))));
        assert_eq!(err.stage, Stage::Compute);
        assert_eq!(err.message, "explode returned int, not list");
        let t = with_rule(rule("after.nope", "item"), &[]).unwrap();
        let err = failed(run(t, order_insert(5, json!([]))));
        assert_eq!(err.stage, Stage::Compute);
        assert_eq!(err.message, "explode: cel: no such key");

        // An empty list filters the change.
        let t = with_rule(rule("after.items", "item"), &[]).unwrap();
        assert_eq!(
            run(t, order_insert(5, json!([]))),
            Verdict::Filtered(FilterReason::ExplodeEmpty)
        );

        // One element: one output, index 0.
        let t = with_rule(rule("out.after.items", "item"), &[]).unwrap();
        let verdict = run(t, order_insert(5, json!([3])));
        let Verdict::Deliver(Outputs::One(out)) = verdict else {
            panic!("expected one output, got {verdict:?}");
        };
        assert_eq!(out.output_index, 0);
        assert_eq!(out.after.unwrap().0[4], Value::Int(3));

        // `as` colliding with a computed, static or renamed column is a compile error ...
        for collides in [
            ColumnRule {
                compute: [("item".to_owned(), "1".to_owned())].into(),
                ..rule("after.items", "item")
            },
            ColumnRule {
                set: [("item".to_owned(), json!(1))].into(),
                ..rule("after.items", "item")
            },
            ColumnRule {
                rename: [("email".to_owned(), "item".to_owned())].into(),
                ..rule("after.items", "item")
            },
        ] {
            let err = with_rule(collides, &[]).unwrap_err();
            assert_eq!(err.field, "columns[0].explode.as");
            assert!(
                err.message.contains("\"item\" is already a column"),
                "{}",
                err.message
            );
        }
        // ... and with a column of the table, a column error.
        let t = with_rule(rule("after.items", "total"), &[]).unwrap();
        let err = failed(run(t, order_insert(5, json!([1, 2]))));
        assert_eq!(err.stage, Stage::Columns);
        assert_eq!(err.message, "total is already a column of the table");
        let err = with_rule(rule("after.items", ""), &[]).unwrap_err();
        assert_eq!(err.field, "columns[0].explode.as");
    }

    #[test]
    fn filter_cannot_read_out() {
        let err = filter("out.op == 'insert'").unwrap_err();
        assert_eq!(err.field, "filter");
        assert_eq!(
            err.message,
            "`out` is only available in drop_if, explode and route"
        );
        let rule = ColumnRule {
            compute: [("x".to_owned(), "out.after.total".to_owned())].into(),
            ..Default::default()
        };
        let err = with_rule(rule, &[]).unwrap_err();
        assert_eq!(err.field, "columns[0].compute.x");
        assert_eq!(
            err.message,
            "`out` is only available in drop_if, explode and route"
        );
        // A macro's own variable named `out` is not the output.
        assert!(passes("after.tags.exists(out, out == 'a')", insert("x")));
    }

    /// The change as read is kept for the expressions only when one reads a row the rule
    /// reshapes; either way they see the right values.
    #[test]
    fn as_read_change_is_seen_through_every_path() {
        let rule = ColumnRule {
            exclude: vec!["email".into()],
            explode: explode("after.items", "item"),
            drop_if: Some("has(out.after.email) || !has(after.email)".into()),
            ..Default::default()
        };
        let t = with_rule(
            rule,
            &[("topic", "after.email + '/' + string(out.after.item)")],
        )
        .unwrap();
        let outputs = all_outputs(run(t, order_insert(5, json!([1, 2]))));
        let topics: Vec<_> = outputs
            .iter()
            .map(|o| {
                o.route
                    .as_deref()
                    .unwrap()
                    .text("topic")
                    .unwrap()
                    .to_owned()
            })
            .collect();
        assert_eq!(topics, ["a@example.com/1", "a@example.com/2"]);
        assert_eq!(column_names(&outputs[0]), ["id", "total", "items", "item"]);
    }

    /// How many changes as read `f` cloned (on this thread).
    fn clones_during(f: impl FnOnce()) -> usize {
        let before = crate::columns::as_read_clones();
        f();
        crate::columns::as_read_clones() - before
    }

    /// An order whose `email` is `u<i>@example.com`.
    fn order_numbered(i: i64) -> Change {
        let mut change = order_insert(i, json!([]));
        change.after.as_mut().unwrap().0[2] = Value::Text(format!("u{i}@example.com"));
        change
    }

    fn topic(change: &Change) -> &str {
        change.route.as_deref().unwrap().text("topic").unwrap()
    }

    #[test]
    fn no_clone_for_column_rule_with_plain_route() {
        let rule = ColumnRule {
            exclude: vec!["total".into()],
            rename: [("email".to_owned(), "mail".to_owned())].into(),
            ..Default::default()
        };
        let t = Arc::new(with_rule(rule, &[("topic", "after.email")]).unwrap());
        let mut runner = t.runner();
        let clones = clones_during(|| {
            for i in 0..1000 {
                let out = delivered(runner.apply(order_numbered(i)));
                // The value as read, under its source name (R2).
                assert_eq!(topic(&out), format!("u{i}@example.com"));
                assert_eq!(column_names(&out), ["id", "mail", "items"]);
            }
        });
        assert_eq!(clones, 0);
    }

    #[test]
    fn no_clone_for_identity_and_route_only() {
        let t = Arc::new(route(&[("topic", "after.email")]).unwrap());
        let mut runner = t.runner();
        let clones = clones_during(|| {
            for i in 0..1000 {
                let out = delivered(runner.apply(order_numbered(i)));
                assert_eq!(topic(&out), format!("u{i}@example.com"));
            }
        });
        assert_eq!(clones, 0);
    }

    #[test]
    fn clone_only_when_needed() {
        let count = |rule: ColumnRule, route: &[(&str, &str)]| {
            let t = Arc::new(with_rule(rule, route).unwrap());
            let mut runner = t.runner();
            clones_during(|| {
                for i in 0..10 {
                    assert!(matches!(
                        runner.apply(order_numbered(i)),
                        Verdict::Deliver(_)
                    ));
                }
            })
        };
        let exclude = || ColumnRule {
            exclude: vec!["total".into()],
            ..Default::default()
        };
        // A route reading `out` and a row of the change as read.
        assert_eq!(
            count(
                exclude(),
                &[("topic", "out.after.email + string(after.total)")]
            ),
            10
        );
        // A drop_if reading an excluded column.
        let rule = ColumnRule {
            drop_if: Some("after.total < 0".into()),
            ..exclude()
        };
        assert_eq!(count(rule, &[]), 10);
        // Only `out` read after shaping: the output stands in for the change as read.
        let rule = ColumnRule {
            drop_if: Some("out.after.id < 0".into()),
            ..exclude()
        };
        assert_eq!(count(rule, &[("topic", "out.after.email")]), 0);
        // A route reading `out` and only key-stable variables.
        assert_eq!(count(exclude(), &[("topic", "out.after.email + table")]), 0);
    }

    #[test]
    fn route_shared_across_explode_outputs() {
        let rule = ColumnRule {
            exclude: vec!["email".into()],
            explode: explode("out.after.items", "item"),
            ..Default::default()
        };
        let t = Arc::new(with_rule(rule, &[("topic", "after.email")]).unwrap());
        let mut outputs = Vec::new();
        let clones = clones_during(|| {
            outputs = all_outputs(t.runner().apply(order_insert(5, json!([1, 2, 3]))));
        });
        assert_eq!(clones, 0);
        assert_eq!(outputs.len(), 3);
        let first = outputs[0].route.as_ref().unwrap();
        assert_eq!(first.text("topic"), Some("a@example.com"));
        for out in &outputs {
            assert!(Arc::ptr_eq(first, out.route.as_ref().unwrap()));
        }
    }

    #[test]
    fn route_before_shaping_errors_and_filters() {
        // A pre-shaping route fails first; an `out` route after the columns fail.
        let mut unknown = order_insert(5, json!([]));
        unknown.schema = None;
        unknown.schema_version = 0;
        let rule = || ColumnRule {
            exclude: vec!["total".into()],
            ..Default::default()
        };
        let err = failed(run(
            with_rule(rule(), &[("topic", "after.nope")]).unwrap(),
            unknown.clone(),
        ));
        assert_eq!(err.stage, Stage::Route);
        assert_eq!(err.message, "topic: cel: no such key");
        let err = failed(run(
            with_rule(rule(), &[("topic", "out.after.nope")]).unwrap(),
            unknown,
        ));
        assert_eq!(err.stage, Stage::Columns);
        // drop_if and an empty explode still filter after a pre-shaping route.
        let rule = ColumnRule {
            drop_if: Some("out.after.total > 1".into()),
            ..Default::default()
        };
        assert_eq!(
            run(
                with_rule(rule, &[("topic", "after.email")]).unwrap(),
                order_insert(5, json!([]))
            ),
            Verdict::Filtered(FilterReason::DropIf)
        );
        let rule = ColumnRule {
            explode: explode("out.after.items", "item"),
            ..Default::default()
        };
        assert_eq!(
            run(
                with_rule(rule, &[("topic", "after.email")]).unwrap(),
                order_insert(5, json!([]))
            ),
            Verdict::Filtered(FilterReason::ExplodeEmpty)
        );
    }

    /// An `out`-free route is evaluated on the change as read, before the rule masks it: it
    /// sees the clear value, and the output carries the masked one.
    #[test]
    fn out_free_route_sees_unmasked_value() {
        let rule = ColumnRule {
            mask: [(
                "email".to_owned(),
                MaskSpec {
                    keep_first: 0,
                    keep_last: 4,
                },
            )]
            .into(),
            ..Default::default()
        };
        let out = delivered(run(
            with_rule(rule, &[("topic", "after.email")]).unwrap(),
            order_insert(1, json!([])),
        ));
        assert_eq!(topic(&out), "a@example.com");
        assert_eq!(
            out.after.as_ref().unwrap().0[2],
            Value::Text("****.com".into())
        );
    }

    /// Per-rule stats: labelled by `name`, else `columns[<i>]`; outputs counted after the
    /// fan-out; only rules that ran; reset by each take.
    #[test]
    fn rule_stats_count_outputs_and_reset() {
        let cfg = TransformConfig {
            columns: vec![
                ColumnRule {
                    tables: vec!["public.users".into()],
                    name: Some("pii".into()),
                    exclude: vec!["age".into()],
                    ..Default::default()
                },
                ColumnRule {
                    tables: vec!["public.orders".into()],
                    explode: explode("after.items", "item"),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let t = Arc::new(Transform::compile(&cfg, KAFKA).unwrap());
        let mut runner = t.runner();
        assert!(runner.take_rule_stats().is_empty());
        for _ in 0..2 {
            assert_eq!(
                all_outputs(runner.apply(order_insert(5, json!([1, 2, 3])))).len(),
                3
            );
        }
        delivered(runner.apply(insert("x")));
        let counts = |stats: Vec<(Arc<str>, Option<std::time::Duration>, u64)>| {
            stats
                .into_iter()
                .map(|(name, _, outputs)| (name.to_string(), outputs))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            counts(runner.take_rule_stats()),
            [("pii".to_owned(), 1), ("columns[1]".to_owned(), 6)]
        );
        assert!(runner.take_rule_stats().is_empty(), "reset by the take");
        // A rule that filters (explode_empty) ran, with no output.
        assert_eq!(
            runner.apply(order_insert(5, json!([]))),
            Verdict::Filtered(FilterReason::ExplodeEmpty)
        );
        assert_eq!(
            counts(runner.take_rule_stats()),
            [("columns[1]".to_owned(), 0)]
        );

        // A matched rule with a step beyond the projection is timed; `pii` (exclude only) is not
        // (R14).
        let timers = crate::columns::rule_timers();
        runner.apply(order_insert(5, json!([1])));
        assert_eq!(
            crate::columns::rule_timers() - timers,
            1,
            "a matched rule is timed"
        );

        // No rule matches, or no rule at all: nothing ran, and no clock was read.
        let cfg = TransformConfig {
            columns: vec![cfg.columns[1].clone()],
            ..Default::default()
        };
        let mut unmatched = Arc::new(Transform::compile(&cfg, KAFKA).unwrap()).runner();
        let mut no_rules = Arc::new(route(&[("topic", "table")]).unwrap()).runner();
        let timers = crate::columns::rule_timers();
        for _ in 0..10 {
            delivered(unmatched.apply(insert("x")));
            delivered(no_rules.apply(order_insert(5, json!([1, 2]))));
        }
        assert_eq!(crate::columns::rule_timers(), timers);
        assert!(unmatched.take_rule_stats().is_empty());
        assert!(no_rules.take_rule_stats().is_empty());
        assert!(
            Arc::new(Transform::identity())
                .runner()
                .take_rule_stats()
                .is_empty()
        );
    }

    fn enrich_config(join_on: &str) -> crate::EnrichConfig {
        crate::EnrichConfig {
            name: "customer".into(),
            tables: vec!["public.orders".into()],
            query: "SELECT id, name FROM customers WHERE id = ANY($1::int8[])".into(),
            key: "id".into(),
            join_on: join_on.into(),
            required: false,
            dsn: None,
            timeout: crate::EnrichConfig::default_timeout(),
            max_connections: crate::EnrichConfig::default_max_connections(),
        }
    }

    fn enriching(join_on: &str, config: TransformConfig) -> Result<Transform, CompileError> {
        Transform::compile(
            &TransformConfig {
                enrich: vec![enrich_config(join_on)],
                ..config
            },
            KAFKA,
        )
    }

    /// `change` with `enriched.customer` set to `row`.
    fn with_customer(mut change: Change, row: Option<serde_json::Value>) -> Change {
        change.enriched = Some(Arc::new([("customer".to_owned(), row)].into()));
        change
    }

    #[test]
    fn enriched_is_readable_after_the_filter() {
        let acme = || with_customer(order_insert(5, json!([])), Some(json!({"name": "Acme"})));
        // An `out`-free route, evaluated before shaping, reads it from the change as read.
        let t = enriching(
            "after.id",
            TransformConfig {
                route: [("topic".to_owned(), "enriched.customer.name".to_owned())].into(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            delivered(run(t, acme())).route.unwrap().text("topic"),
            Some("Acme")
        );
        // compute, drop_if and `out.enriched` in a route.
        let rule = ColumnRule {
            compute: [(
                "who".to_owned(),
                "enriched.customer == null ? '' : enriched.customer.name".to_owned(),
            )]
            .into(),
            drop_if: Some("enriched.customer == null".into()),
            ..Default::default()
        };
        let t = Arc::new(with_rule(rule, &[("topic", "out.enriched.customer.name")]).unwrap());
        let out = delivered(t.runner().apply(acme()));
        assert_eq!(
            out.after.unwrap().0.last(),
            Some(&Value::Text("Acme".into()))
        );
        assert_eq!(out.route.unwrap().text("topic"), Some("Acme"));
        let gone = t
            .runner()
            .apply(with_customer(order_insert(5, json!([])), None));
        assert_eq!(gone, Verdict::Filtered(FilterReason::DropIf));
        // A change no enrichment matched reads an empty map.
        let t = route(&[("topic", "string(size(enriched))")]).unwrap();
        assert_eq!(
            delivered(run(t, insert("x"))).route.unwrap().text("topic"),
            Some("0")
        );
    }

    #[test]
    fn enriched_is_a_compile_error_in_filter_and_join_on() {
        let not_here = "`enriched` is not available in filter or join_on";
        let err = filter("enriched.customer != null").unwrap_err();
        assert_eq!(
            (err.field.as_str(), err.message.as_str()),
            ("filter", not_here)
        );
        let err = enriching("enriched.customer.id", TransformConfig::default()).unwrap_err();
        assert_eq!(
            (err.field.as_str(), err.message.as_str()),
            ("enrich[0].join_on", not_here)
        );
        let err = enriching("out.after.id", TransformConfig::default()).unwrap_err();
        assert_eq!(err.field, "enrich[0].join_on");
        assert_eq!(
            err.message,
            "`out` is only available in drop_if, explode and route"
        );
        let err = enriching("after.id +", TransformConfig::default()).unwrap_err();
        assert_eq!(err.field, "enrich[0].join_on");
    }

    #[test]
    fn join_values_are_canonical_text() {
        let join = |expr: &str, change: &Change| {
            let t = Arc::new(enriching(expr, TransformConfig::default()).unwrap());
            t.runner().join_value(0, change)
        };
        let o = order_insert(5, json!([]));
        assert_eq!(join("after.total", &o), Ok(Some("5".into())));
        assert_eq!(join("after.email", &o), Ok(Some("a@example.com".into())));
        assert_eq!(join("true", &o), Ok(Some("true".into())));
        assert_eq!(join("5u", &o), Ok(Some("5".into())));
        assert_eq!(join("null", &o), Ok(None));
        // A uuid and a decimal read as their canonical strings.
        let mut row = order_row(5, json!([]));
        row.0[1] = Value::Decimal("1.50".into());
        row.0[2] = Value::Uuid([0xAB; 16]);
        let odd = order(Op::Insert, Some(row));
        assert_eq!(join("after.total", &odd), Ok(Some("1.50".into())));
        assert_eq!(
            join("after.email", &odd),
            Ok(Some("abababab-abab-abab-abab-abababababab".into()))
        );
        // Absent: a missing column, a plain select from a row the change lacks.
        assert_eq!(join("after.nope", &o), Ok(None));
        let delete = order(Op::Delete, None);
        assert_eq!(join("after.total", &delete), Ok(None));
        assert_eq!(
            join("after != null ? after.total : before.total", &delete),
            Ok(Some("1".into()))
        );
        // `join_on` sees a missing row as null, like every expression: `has()` on it, or a
        // null select inside a larger expression, fails the change.
        for expr in [
            "has(after.total) ? after.total : before.total",
            "after.total + 1",
            "string(after.total)",
        ] {
            let err = join(expr, &delete).unwrap_err();
            assert_eq!(err.stage, Stage::Enrich, "{expr}");
            assert!(err.message.starts_with("join_on: cel: "), "{expr}: {err}");
        }
        // Other types and evaluation errors fail the change, stage `enrich`.
        let err = join("1.5", &o).unwrap_err();
        assert_eq!(err.stage, Stage::Enrich);
        assert_eq!(
            err.message,
            "join_on returned double; use int, text, uuid, decimal or bool"
        );
        assert_eq!(
            err.to_string(),
            "enrich: join_on returned double; use int, text, uuid, decimal or bool"
        );
        let err = join("after.items", &o).unwrap_err();
        assert_eq!(
            err.message,
            "join_on returned list; use int, text, uuid, decimal or bool"
        );
        let err = join("after.total / 0", &o).unwrap_err();
        assert_eq!(err.message, "join_on: cel: division by zero");
    }

    #[test]
    fn apply_is_select_and_filter_then_finish() {
        let t = Arc::new(
            enriching(
                "after.id",
                TransformConfig {
                    filter: Some("after.total > 1".into()),
                    route: [("topic".to_owned(), "table".to_owned())].into(),
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        assert!(!t.is_identity());
        let mut runner = t.runner();
        assert_eq!(
            runner.select_and_filter(&order_insert(1, json!([]))),
            Some(Verdict::Filtered(FilterReason::Filter))
        );
        let kept = order_insert(5, json!([]));
        assert_eq!(runner.select_and_filter(&kept), None);
        assert_eq!(runner.finish(kept.clone()), runner.apply(kept));
        let names: Vec<_> = t.enrichments().iter().map(|e| e.name()).collect();
        assert_eq!(names, ["customer"]);
        assert!(t.enrichments()[0].matches("public", "orders"));
        assert!(!t.enrichments()[0].matches("public", "users"));
        assert!(!t.enrichments()[0].required());
        // An enrichment alone is not the identity transform.
        let only = enriching("after.id", TransformConfig::default()).unwrap();
        assert!(!only.is_identity());
    }

    #[test]
    fn join_on_missing_key_is_null_and_warns_once() {
        let t = Arc::new(enriching("after.totl", TransformConfig::default()).unwrap());
        let runner = t.runner();
        let o = order_insert(5, json!([]));
        let logs = walle_testkit::logs::capture(|| {
            for _ in 0..3 {
                assert_eq!(runner.join_value(0, &o), Ok(None));
            }
        });
        assert_eq!(
            logs.matches("join_on names a column the change does not have")
                .count(),
            1,
            "{logs}"
        );
        assert!(logs.contains("enrichment=customer"), "{logs}");
        assert!(logs.contains("key=totl"), "{logs}");
    }
}
