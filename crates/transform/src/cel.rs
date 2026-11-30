//! CEL filter and route expressions (R1, R2).
//!
//! One [`Env`] per transform; per change, one [`Context`] over a [`Resolver`] that converts each
//! variable from the change only when the expression reads it, at most once per evaluation, and
//! borrows text from the change instead of copying it.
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
const VARIABLES: [&str; 11] = [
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
];

/// Indexes into [`VARIABLES`] that are the same for every change of one key: `source`, `schema`,
/// `table` and `key`. A route built only from these keeps a key on one target.
const KEY_STABLE_VARIABLES: [usize; 4] = [1, 2, 3, 4];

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
    reads: [bool; VARIABLES.len()],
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

/// What the expressions decided for one change.
#[derive(Debug, PartialEq)]
pub(crate) enum Outcome {
    Filtered,
    /// `None`: no route field was set.
    Deliver(Option<Route>),
}

fn env() -> Env {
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
            .map(|src| compile_one(&env, "filter", src))
            .transpose()?;
        let route = route
            .iter()
            .zip(fields)
            .map(|((name, src), field)| {
                Ok(RouteExpr {
                    name: name.clone(),
                    kind: field.kind,
                    expr: compile_one(&env, &format!("route.{name}"), src)?,
                })
            })
            .collect::<Result<_, CompileError>>()?;
        Ok(Some(Cel {
            env: Arc::new(env),
            filter,
            route,
        }))
    }

    /// Whether a route expression reads any variable other than `source`, `schema`, `table` and
    /// `key`.
    pub(crate) fn route_may_split_keys(&self) -> bool {
        self.route.iter().any(|r| {
            r.expr
                .reads
                .iter()
                .enumerate()
                .any(|(i, &read)| read && !KEY_STABLE_VARIABLES.contains(&i))
        })
    }

    /// Evaluates the filter, then the route expressions, on `change` as read (R2).
    pub(crate) fn apply(&self, change: &Change) -> Result<Outcome, TransformError> {
        let resolver = Resolver::new(change);
        let mut ctx = Context::with_env(Arc::clone(&self.env));
        ctx.set_variable_resolver(&resolver);
        if let Some(filter) = &self.filter {
            let fail = |message| TransformError {
                stage: Stage::Filter,
                message,
            };
            match filter.program.execute(&ctx) {
                Ok(::cel::Value::Bool(true)) => {}
                Ok(::cel::Value::Bool(false)) => return Ok(Outcome::Filtered),
                Ok(other) => {
                    return Err(fail(format!(
                        "filter returned {}, not bool",
                        type_name(&other)
                    )));
                }
                Err(err) => return Err(fail(eval_message(&self.env, &err))),
            }
        }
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
        Ok(Outcome::Deliver(
            (!fields.is_empty()).then_some(Route(fields)),
        ))
    }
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

fn compile_one(env: &Env, field: &str, src: &str) -> Result<Expression, CompileError> {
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
    let reads = check(env, &program).map_err(err)?;
    Ok(Expression { program, reads })
}

/// R1: every variable is declared, a macro-bound name, a type name or the namespace of a
/// registered function (`math` in `math.abs(x)`); every function is registered or an operator.
fn check(env: &Env, program: &Program) -> Result<[bool; VARIABLES.len()], String> {
    let mut calls = Calls::default();
    walk(env, program.expression(), &mut calls);
    let references = program.references();
    let mut variables = references.variables();
    variables.sort_unstable();
    let mut reads = [false; VARIABLES.len()];
    for name in variables {
        if let Some(i) = VARIABLES.iter().position(|v| *v == name) {
            reads[i] = true;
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
    Ok(reads)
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

/// The variables of one change, each built on first lookup and kept for the evaluation.
struct Resolver<'a> {
    change: &'a Change,
    cache: [OnceLock<Box<dyn Val + 'a>>; VARIABLES.len()],
}

impl<'a> Resolver<'a> {
    fn new(change: &'a Change) -> Self {
        Resolver {
            change,
            cache: Default::default(),
        }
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
fn time_tz(micros: i64, offset_secs: i32) -> String {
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
fn uuid(u: &[u8; 16]) -> String {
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
        ColumnRule, CompileError, FilterReason, Stage, Transform, TransformConfig, TransformError,
        Verdict,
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
                         schema_version, txn, origin";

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
            Verdict::Deliver(c) => c,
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
}
