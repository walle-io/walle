//! The per-table types modules (P5, P12, R30): one module per source, `walle_types.<source>`
//! ([`module_name`]), with one `<Name>`, `<Name>Key` and `<Name>Update` TypedDict per table and
//! the `<Name>Change` alias over the SDK's change classes. Two sources' tables never share a
//! module, so they never collide; two tables of one source whose names map to one Python name are
//! refused ([`generate`]'s error), never renamed.

use walle_core::schema::Column;

/// One table to generate types for.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "check", derive(serde::Serialize, serde::Deserialize))]
pub struct TableStub {
    pub namespace: String,
    pub table: String,
    /// In row order; `key_ordinal` marks the key columns.
    pub columns: Vec<Column>,
    /// `REPLICA IDENTITY FULL`: before images hold the full row, otherwise the key only.
    pub full_identity: bool,
}

/// The SDK, `typing` and standard library names the module uses (R31). It imports each under
/// its `_`-prefixed alias ([`private`]), so a table's class name (PascalCase, never starting with
/// `_`) never takes one: a table `public.update` is the class `Update`, beside the SDK's
/// `_Update`.
const IMPORTED: [&str; 16] = [
    "TypedDict",
    "Insert",
    "Read",
    "Update",
    "Delete",
    "Unchanged",
    "EndOfDay",
    "Infinity",
    "Json",
    "JsonNull",
    "JsonValue",
    "Decimal",
    "UUID",
    "date",
    "datetime",
    "time",
];

/// `ty` (a type expression over the unaliased names) with every [`IMPORTED`] name as the
/// module's private alias: `Decimal | None` is `_Decimal | None`.
fn private(ty: &str) -> String {
    let mut out = String::with_capacity(ty.len() + 8);
    let mut word = String::new();
    let flush = |word: &mut String, out: &mut String| {
        if IMPORTED.contains(&word.as_str()) {
            out.push('_');
        }
        out.push_str(word);
        word.clear();
    };
    for c in ty.chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            word.push(c);
        } else {
            flush(&mut word, &mut out);
            out.push(c);
        }
    }
    flush(&mut word, &mut out);
    out
}

/// Python keywords: such a column name cannot be a class-syntax TypedDict field.
const KEYWORDS: [&str; 35] = [
    "False", "None", "True", "and", "as", "assert", "async", "await", "break", "class", "continue",
    "def", "del", "elif", "else", "except", "finally", "for", "from", "global", "if", "import",
    "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise", "return", "try", "while",
    "with", "yield",
];

/// Fixed-length Postgres types: never stored out of line, so never an unchanged TOAST value.
/// Every other type (varlena, or one walle does not know) may be (R9: fail closed).
const FIXED_LENGTH: [&str; 25] = [
    "bool",
    "int2",
    "int4",
    "int8",
    "oid",
    "float4",
    "float8",
    "date",
    "time",
    "timetz",
    "timestamp",
    "timestamptz",
    "uuid",
    "interval",
    "money",
    "char",
    "name",
    "macaddr",
    "macaddr8",
    "point",
    "box",
    "line",
    "lseg",
    "circle",
    "pg_lsn",
];

/// The walle `Value` kind the source decodes a Postgres type into (P13). The stubs type a column
/// by it, and the runtime (`convert`) checks a function's outputs against it, so the two agree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValueKind {
    Bool,
    Int,
    Float,
    Decimal,
    Text,
    Bytes,
    Json,
    Timestamp,
    TimestampTz,
    Date,
    Time,
    TimeTz,
    Uuid,
}

impl ValueKind {
    /// The kind of a value of the Postgres type `type_name`; `None` for a type walle does not
    /// model (see [`column_kind`]). Arrays are handled by the callers (a `_` prefix).
    pub(crate) fn of(type_name: &str) -> Option<Self> {
        Some(match type_name {
            "bool" => Self::Bool,
            "int2" | "int4" | "int8" | "oid" => Self::Int,
            "float4" | "float8" => Self::Float,
            "numeric" => Self::Decimal,
            "bytea" => Self::Bytes,
            "json" | "jsonb" => Self::Json,
            "date" => Self::Date,
            "time" => Self::Time,
            "timetz" => Self::TimeTz,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::TimestampTz,
            "uuid" => Self::Uuid,
            // Delivered as their Postgres text output: etl's text codec (at the pinned rev) has no
            // arm for them, so they fall through to `Cell::String` (and their arrays, `_box`
            // included, to `ArrayCell::String`).
            "text" | "varchar" | "bpchar" | "char" | "name" | "xml" | "inet" | "cidr"
            | "macaddr" | "macaddr8" | "interval" | "money" | "bit" | "varbit" | "point"
            | "box" | "line" | "lseg" | "path" | "polygon" | "circle" | "tsvector" | "tsquery"
            | "pg_lsn" | "txid_snapshot" | "int4range" | "int8range" | "numrange" | "tsrange"
            | "tstzrange" | "daterange" | "int4multirange" | "int8multirange" | "nummultirange"
            | "tsmultirange" | "tstzmultirange" | "datemultirange" => Self::Text,
            _ => return None,
        })
    }

    /// The Python type a value of this kind is (P13).
    pub(crate) fn python(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Int => "int",
            Self::Float => "float",
            Self::Decimal => "Decimal",
            Self::Text => "str",
            Self::Bytes => "bytes",
            // A top-level JSON null is `JSON_NULL` (R16); `Json` admits `None`, which is SQL NULL.
            Self::Json => "Json | JsonNull",
            // ±infinity are `walle.INFINITY`/`NEG_INFINITY` (R23).
            Self::Timestamp | Self::TimestampTz => "datetime | Infinity",
            Self::Date => "date | Infinity",
            // 24:00:00 is `EndOfDay` (R22): `time` cannot hold it.
            Self::Time | Self::TimeTz => "time | EndOfDay",
            Self::Uuid => "UUID",
        }
    }
}

/// Whether a column of `type_name` may hold an unchanged TOAST value (R9): any type that is not
/// fixed-length, including one walle does not know (fail closed).
pub(crate) fn toastable(type_name: &str) -> bool {
    !FIXED_LENGTH.contains(&type_name)
}

/// The kind of a column's values, by its schema type name: the one mapping the stubs type a
/// column by and the runtime (`convert`) checks outputs against, so ty and the runtime agree.
///
/// `None` for a column with no type to check: computed (by the built-ins or an earlier
/// function), a built-in's `set` of an array or a null, or a column of the worker's positional
/// fallback schema (`unknown`). A built-in's `set` of another value carries walle's own value
/// name (`int`, `decimal`, ...). A Postgres type walle does not model (an enum, a domain,
/// citext, hstore, the reg* types, int2vector) is delivered as its text output, so it is text
/// (R17, R20).
pub(crate) fn column_kind(type_name: &str) -> Option<ValueKind> {
    Some(match type_name {
        // `unknown`: the worker's positional schema, for a change whose schema is missing.
        "computed" | "array" | "null" | "unknown" => return None,
        "int" => ValueKind::Int,
        "float" => ValueKind::Float,
        "decimal" => ValueKind::Decimal,
        "bytes" => ValueKind::Bytes,
        "json" => ValueKind::Json,
        other => ValueKind::of(other).unwrap_or(ValueKind::Text),
    })
}

/// A batch frame column's type (P12, R28): from the column's schema entry alone, never from the
/// values of a batch, so a row gets the same frame dtype whatever its batch-mates hold. walle
/// builds frames by it, and the stubs record it (`__walle_frames__`) for `walle.testing`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameType {
    Bool,
    Int,
    Float,
    /// `Decimal(38, scale)`: a numeric whose typmod fixes a precision of at most 38.
    Decimal(i8),
    /// String holding the exact decimal text: an unconstrained or wider numeric.
    DecimalText,
    Text,
    Bytes,
    /// String holding the JSON text.
    Json,
    /// String holding the hyphenated lowercase UUID.
    Uuid,
    Timestamp,
    TimestampTz,
    Date,
    Time,
    TimeTz,
    /// String holding the payload v1 typed value (`{"t":..,"v":..}`): a column with no type
    /// (computed, positional, a built-in's array or null).
    Wire,
    /// One-dimensional; a multi-dimensional value fails its change.
    List(Box<FrameType>),
}

/// The widest decimal precision of Arrow and Polars.
pub(crate) const MAX_DECIMAL_PRECISION: i64 = 38;

impl FrameType {
    /// The frame type of `column`: its kind (R17, R20), a numeric's scale from its typmod
    /// (`source["typmod"]`, Postgres' `((precision << 16) | scale) + 4`).
    pub fn of(column: &Column) -> FrameType {
        let typmod = column.source.get("typmod").and_then(|t| t.as_i64());
        let scalar = |kind: ValueKind| match kind {
            ValueKind::Bool => FrameType::Bool,
            ValueKind::Int => FrameType::Int,
            ValueKind::Float => FrameType::Float,
            ValueKind::Decimal => numeric(typmod),
            ValueKind::Text => FrameType::Text,
            ValueKind::Bytes => FrameType::Bytes,
            ValueKind::Json => FrameType::Json,
            ValueKind::Timestamp => FrameType::Timestamp,
            ValueKind::TimestampTz => FrameType::TimestampTz,
            ValueKind::Date => FrameType::Date,
            ValueKind::Time => FrameType::Time,
            ValueKind::TimeTz => FrameType::TimeTz,
            ValueKind::Uuid => FrameType::Uuid,
        };
        match column.type_name.strip_prefix('_') {
            Some(element) => column_kind(element)
                .map_or(FrameType::Wire, |k| FrameType::List(Box::new(scalar(k)))),
            None => column_kind(&column.type_name).map_or(FrameType::Wire, scalar),
        }
    }

    /// Its name in `__walle_frames__`: `int`, `decimal:2`, `list:text`, ...
    pub fn spec(&self) -> String {
        match self {
            FrameType::Bool => "bool".into(),
            FrameType::Int => "int".into(),
            FrameType::Float => "float".into(),
            FrameType::Decimal(s) => format!("decimal:{s}"),
            FrameType::DecimalText => "decimal_text".into(),
            FrameType::Text => "text".into(),
            FrameType::Bytes => "bytes".into(),
            FrameType::Json => "json".into(),
            FrameType::Uuid => "uuid".into(),
            FrameType::Timestamp => "timestamp".into(),
            FrameType::TimestampTz => "timestamp_tz".into(),
            FrameType::Date => "date".into(),
            FrameType::Time => "time".into(),
            FrameType::TimeTz => "time_tz".into(),
            FrameType::Wire => "wire".into(),
            FrameType::List(inner) => format!("list:{}", inner.spec()),
        }
    }
}

/// A numeric's frame type by its typmod: `Decimal(38, scale)` when it fixes a precision of at most
/// 38 and a scale in `[0, precision]`, else exact text.
fn numeric(typmod: Option<i64>) -> FrameType {
    let Some(v) = typmod.and_then(|t| t.checked_sub(4)).filter(|v| *v >= 0) else {
        return FrameType::DecimalText;
    };
    let precision = (v >> 16) & 0xffff;
    // An 11-bit two's complement scale (Postgres 15 allows a negative one).
    let raw = v & 0x7ff;
    let scale = if raw & 0x400 != 0 { raw - 0x800 } else { raw };
    match (1..=MAX_DECIMAL_PRECISION).contains(&precision) && (0..=precision).contains(&scale) {
        true => FrameType::Decimal(i8::try_from(scale).expect("at most 38")),
        false => FrameType::DecimalText,
    }
}

/// The Python type of a value of a column of `type_name` (P13); arrays are handled by
/// [`python_type`].
fn scalar_type(type_name: &str) -> Option<&'static str> {
    column_kind(type_name).map(ValueKind::python)
}

/// The Python type of a column of `type_name`, without its nullability; `None` for a computed
/// column (typed `object`). An array element may be null.
fn python_type(type_name: &str) -> Option<String> {
    if let Some(element) = type_name.strip_prefix('_') {
        return scalar_type(element).map(|e| match e {
            "Json | JsonNull" => "list[Json | JsonNull]".to_owned(),
            e => format!("list[{e} | None]"),
        });
    }
    scalar_type(type_name).map(str::to_owned)
}

/// How a column is typed in each TypedDict.
struct Field<'a> {
    name: &'a str,
    /// In the row and key TypedDicts.
    row: String,
    /// In the update's after image.
    update: String,
    key_ordinal: Option<u16>,
}

fn field(column: &Column) -> Field<'_> {
    let (row, update) = match python_type(&column.type_name) {
        // A computed column; `object` already admits `None` and `UNCHANGED`.
        None => ("object".to_owned(), "object".to_owned()),
        Some(base) => {
            let row = match (column.nullable, base.as_str()) {
                // `Json` admits a top-level `None` (SQL NULL); `JsonValue` does not (P12).
                (false, "Json | JsonNull") => "JsonValue | JsonNull".to_owned(),
                (_, "Json | JsonNull") => base,
                (true, _) => format!("{base} | None"),
                (false, _) => base,
            };
            let update = match toastable(&column.type_name) {
                false => row.clone(),
                true => format!("{row} | Unchanged"),
            };
            (row, update)
        }
    };
    Field {
        name: &column.name,
        row,
        update,
        key_ordinal: column.key_ordinal,
    }
}

/// The PascalCase of `<namespace><table>` with `public` left out: ASCII letters and digits are
/// kept, anything else separates words. `Table` when nothing is left, `T` before a leading digit.
///
/// Limitation: non-ASCII letters are dropped, so a table named only in another script becomes
/// `Table`, and two such tables of one source are refused ([`class_names`]).
fn base_name(namespace: &str, table: &str) -> String {
    let parts: &[&str] = match namespace {
        "public" => &[table],
        _ => &[namespace, table],
    };
    let mut name = String::new();
    for word in parts
        .iter()
        .flat_map(|p| p.split(|c: char| !c.is_ascii_alphanumeric()))
    {
        let mut chars = word.chars();
        if let Some(first) = chars.next() {
            name.push(first.to_ascii_uppercase());
            name.extend(chars);
        }
    }
    match name.chars().next() {
        None => "Table".to_owned(),
        Some(c) if c.is_ascii_digit() => format!("T{name}"),
        // `None`, `True` and `False` cannot be class names: escaped, like a source id (R31).
        Some(_) if KEYWORDS.contains(&name.as_str()) => format!("{name}_"),
        Some(_) => name,
    }
}

/// The names a table's class name `name` defines.
fn defined(name: &str) -> [String; 4] {
    [
        name.to_owned(),
        format!("{name}Key"),
        format!("{name}Update"),
        format!("{name}Change"),
    ]
}

/// `tables`' indices ordered by `(namespace, table)`: names and the module do not depend on the
/// order the tables were given in.
fn sorted(tables: &[TableStub]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..tables.len()).collect();
    order.sort_by(|&a, &b| {
        (&tables[a].namespace, &tables[a].table).cmp(&(&tables[b].namespace, &tables[b].table))
    });
    order
}

/// The class name of each of `tables`, in their order: [`base_name`]. Refused (R30) when one of
/// its names (it, `<Name>Key`, `<Name>Update`, `<Name>Change`) is one of another table's names:
/// the error names both tables, so the user can rename one or leave it out of the pipeline. The
/// module's own names are private aliases (R31), so no table collides with them. Names never get
/// a numeric suffix, so a type's name never depends on which other tables a pipeline selects.
pub fn class_names(tables: &[TableStub]) -> Result<Vec<String>, String> {
    let mut taken: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut names = vec![String::new(); tables.len()];
    let qualified = |i: usize| format!("{}.{}", tables[i].namespace, tables[i].table);
    for i in sorted(tables) {
        let name = base_name(&tables[i].namespace, &tables[i].table);
        for defined in defined(&name) {
            if let Some(&other) = taken.get(&defined) {
                return Err(format!(
                    "tables {} and {} both take the Python type name {defined} in walle_types; \
                     rename one of them or leave one out of the pipeline's tables",
                    qualified(other),
                    qualified(i)
                ));
            }
        }
        for defined in defined(&name) {
            taken.insert(defined, i);
        }
        names[i] = name;
    }
    Ok(names)
}

/// The Python module of `source_id`'s types (R30): `walle_types.<id>`, the id with every
/// character other than an ASCII letter, digit or `_` replaced by `_`, a leading digit (or an
/// empty id) prefixed with `_`, and a Python keyword suffixed with `_`.
pub fn module_name(source_id: &str) -> String {
    let mut id: String = source_id
        .chars()
        .map(|c| match c.is_ascii_alphanumeric() || c == '_' {
            true => c,
            false => '_',
        })
        .collect();
    if id.chars().next().is_none_or(|c| c.is_ascii_digit()) {
        id.insert(0, '_');
    }
    if KEYWORDS.contains(&id.as_str()) {
        id.push('_');
    }
    format!("walle_types.{id}")
}

/// `s` inside a double-quoted (or triple-quoted) Python string: backslashes, double quotes and
/// control characters escaped.
fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Whether `name` can be a field of a class-syntax TypedDict: an ASCII identifier that is not a
/// keyword, is not mangled as a private name, and does not shadow a name the annotations use (a
/// builtin, or one of the module's private aliases, R31).
fn plain_field(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !KEYWORDS.contains(&name)
        // A class body mangles `__x` (not ending in `__`) to `_Class__x`.
        && !(name.starts_with("__") && !name.ends_with("__"))
        && !name
            .strip_prefix('_')
            .is_some_and(|n| IMPORTED.contains(&n))
        && !matches!(
            name,
            "bool" | "int" | "float" | "str" | "bytes" | "list" | "object"
        )
}

/// `names` imported under their private aliases (R31): `Decimal as _Decimal, UUID as _UUID`.
fn aliased(names: &[&str]) -> String {
    names
        .iter()
        .map(|n| format!("{n} as _{n}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// One TypedDict: class syntax with a docstring when every field allows it, else the functional
/// form.
fn typed_dict(out: &mut String, name: &str, doc: &str, fields: &[(&str, &str)]) {
    if fields.iter().all(|(f, _)| plain_field(f)) {
        out.push_str(&format!(
            "class {name}(_TypedDict):\n    \"\"\"{doc}\"\"\"\n"
        ));
        if !fields.is_empty() {
            out.push('\n');
        }
        for (f, t) in fields {
            out.push_str(&format!("    {f}: {}\n", private(t)));
        }
    } else {
        let fields: Vec<String> = fields
            .iter()
            .map(|(f, t)| format!("\"{}\": {}", escape(f), private(t)))
            .collect();
        out.push_str(&format!(
            "# {doc}\n{name} = _TypedDict(\"{name}\", {{{}}})\n",
            fields.join(", ")
        ));
    }
}

/// One source's types module (`walle_types.<source>`, [`module_name`]) for `tables`, all of that
/// source: per table (in `(namespace, table)` order) the row
/// TypedDict `<Name>`, the key `<Name>Key` (key columns in key order), the update's after image
/// `<Name>Update` (every column that may be an unchanged TOAST value also typed `Unchanged`, R9)
/// and `<Name>Change` over the SDK's change classes (R7), whose before image is the row under
/// `REPLICA IDENTITY FULL` and the key otherwise. A Postgres type walle does not model is typed
/// `str`, as it is delivered as text (R20); only a computed column is `object`. The module's
/// docstring lists every table's name.
/// `__walle_tables__` maps each `<Name>` to its `<namespace>.<table>` and whether it has `REPLICA
/// IDENTITY FULL`, for walle's annotation pass; `__walle_frames__` each `<Name>`'s columns to their
/// batch frame types ([`FrameType::spec`]), for `walle.testing`. Fails when two tables (or a
/// table and the module) take one Python name ([`class_names`], R30).
pub fn generate(tables: &[TableStub]) -> Result<String, String> {
    let names = class_names(tables)?;
    let order = sorted(tables);
    let fields: Vec<Vec<Field<'_>>> = tables
        .iter()
        .map(|t| t.columns.iter().map(field).collect())
        .collect();

    let mut doc = String::from(
        "Per-table types for walle functions. Generated by `walle types generate`; do not edit.\n",
    );
    if !tables.is_empty() {
        doc.push_str("\nTables:\n");
        for &i in &order {
            let t = &tables[i];
            doc.push_str(&format!(
                "    {}.{} -> {}\n",
                escape(&t.namespace),
                escape(&t.table),
                names[i]
            ));
        }
    }
    let used = |ty: &str| {
        fields
            .iter()
            .flatten()
            .any(|f| f.row.contains(ty) || f.update.contains(ty))
    };
    let mut out = format!("\"\"\"{doc}\"\"\"\n\n");
    let datetime: Vec<&str> = ["date", "datetime", "time"]
        .into_iter()
        .filter(|t| {
            fields.iter().flatten().any(|f| {
                f.row
                    .split(|c: char| !c.is_ascii_alphanumeric())
                    .any(|w| w == *t)
            })
        })
        .collect();
    if !datetime.is_empty() {
        out.push_str(&format!("from datetime import {}\n", aliased(&datetime)));
    }
    if used("Decimal") {
        out.push_str("from decimal import Decimal as _Decimal\n");
    }
    out.push_str("from typing import TypedDict as _TypedDict\n");
    if used("UUID") {
        out.push_str("from uuid import UUID as _UUID\n");
    }
    out.push('\n');
    let sdk: Vec<&str> = [
        ("Delete", true),
        ("EndOfDay", used("EndOfDay")),
        ("Infinity", used("Infinity")),
        ("Insert", true),
        ("Read", true),
        ("Unchanged", used("Unchanged")),
        ("Update", true),
    ]
    .into_iter()
    .filter_map(|(name, wanted)| wanted.then_some(name))
    .collect();
    out.push_str(&format!("from walle import {}\n", aliased(&sdk)));
    let json: Vec<&str> = ["Json", "JsonNull", "JsonValue"]
        .into_iter()
        .filter(|t| {
            fields.iter().flatten().any(|f| {
                [&f.row, &f.update].iter().any(|ty| {
                    ty.split(|c: char| !c.is_ascii_alphanumeric())
                        .any(|w| w == *t)
                })
            })
        })
        .collect();
    if !json.is_empty() {
        out.push_str(&format!("from walle.values import {}\n", aliased(&json)));
    }

    // Machine-readable for walle's annotation pass (R7): each `<Name>`'s table and whether it has
    // REPLICA IDENTITY FULL (its before image is the row).
    out.push_str("\n__walle_tables__: dict[str, tuple[str, bool]] = {");
    if !tables.is_empty() {
        out.push('\n');
        for &i in &order {
            let t = &tables[i];
            out.push_str(&format!(
                "    \"{}\": (\"{}.{}\", {}),\n",
                names[i],
                escape(&t.namespace),
                escape(&t.table),
                if t.full_identity { "True" } else { "False" }
            ));
        }
    }
    out.push_str(
        "}\n\"\"\"Each generated `<Name>`: its table and whether it has REPLICA IDENTITY FULL.\"\"\"\n",
    );
    // For `walle.testing`, which builds batch frames by them as walle does (P12, R28).
    out.push_str("\n__walle_frames__: dict[str, dict[str, str]] = {");
    if !tables.is_empty() {
        out.push('\n');
        for &i in &order {
            let columns: Vec<String> = tables[i]
                .columns
                .iter()
                .map(|c| format!("\"{}\": \"{}\"", escape(&c.name), FrameType::of(c).spec()))
                .collect();
            out.push_str(&format!(
                "    \"{}\": {{{}}},\n",
                names[i],
                columns.join(", ")
            ));
        }
    }
    out.push_str("}\n\"\"\"Each generated `<Name>`: its columns' batch frame types (P12).\"\"\"\n");

    for &i in &order {
        let t = &tables[i];
        let name = &names[i];
        let qualified = format!("{}.{}", escape(&t.namespace), escape(&t.table));
        let fields = &fields[i];
        let mut key: Vec<&Field<'_>> = fields.iter().filter(|f| f.key_ordinal.is_some()).collect();
        key.sort_by_key(|f| f.key_ordinal);

        out.push_str("\n\n");
        let row: Vec<(&str, &str)> = fields.iter().map(|f| (f.name, f.row.as_str())).collect();
        typed_dict(&mut out, name, &format!("A row of {qualified}."), &row);
        out.push_str("\n\n");
        let key: Vec<(&str, &str)> = key.iter().map(|f| (f.name, f.row.as_str())).collect();
        typed_dict(
            &mut out,
            &format!("{name}Key"),
            &format!("The key of {qualified}."),
            &key,
        );
        out.push_str("\n\n");
        let update: Vec<(&str, &str)> =
            fields.iter().map(|f| (f.name, f.update.as_str())).collect();
        typed_dict(
            &mut out,
            &format!("{name}Update"),
            &format!(
                "The after image of an update of {qualified}: an unchanged TOAST column holds \
                 `walle.UNCHANGED`."
            ),
            &update,
        );
        let before = match t.full_identity {
            true => name.clone(),
            false => format!("{name}Key"),
        };
        out.push_str(&format!(
            "\n\ntype {name}Change = (\n    _Insert[{name}, {name}Key]\n    | _Read[{name}, {name}Key]\n    \
             | _Update[{name}Update, {name}Key, {before}]\n    | _Delete[{name}Key, {before}]\n)\n\
             \"\"\"A change of {qualified}.\"\"\"\n"
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, type_name: &str, nullable: bool, key: Option<u16>) -> Column {
        Column {
            name: name.into(),
            type_name: type_name.into(),
            nullable,
            key_ordinal: key,
            source: serde_json::Value::Null,
        }
    }

    fn table(namespace: &str, table: &str, columns: Vec<Column>, full: bool) -> TableStub {
        TableStub {
            namespace: namespace.into(),
            table: table.into(),
            columns,
            full_identity: full,
        }
    }

    fn module_of(tables: &[TableStub]) -> String {
        generate(tables).expect("no name collision")
    }

    fn orders() -> TableStub {
        table(
            "public",
            "orders",
            vec![
                col("id", "int8", false, Some(1)),
                col("total", "numeric", false, None),
                col("note", "text", false, None),
                col("comment", "text", true, None),
                col("created_at", "timestamptz", false, None),
                col("payload", "jsonb", true, None),
                col("ref", "uuid", false, None),
                col("tags", "_int4", true, None),
            ],
            false,
        )
    }

    /// Every case of the golden module: `public.orders`, a table outside `public`, a
    /// full-identity table (with a NOT NULL json column) and unknown types (plus column names
    /// that are not identifiers).
    fn golden_tables() -> Vec<TableStub> {
        vec![
            table(
                "sales",
                "orders",
                vec![col("id", "int4", false, Some(1))],
                false,
            ),
            orders(),
            table(
                "audit",
                "events",
                vec![
                    col("id", "int8", false, Some(1)),
                    col("body", "text", false, None),
                    col("at", "timestamptz", false, None),
                    col("doc", "jsonb", false, None),
                    col("opens", "time", false, None),
                ],
                true,
            ),
            // `__secret` would be mangled in a class body: the functional form.
            table(
                "public",
                "mangled",
                vec![
                    col("id", "int4", false, Some(1)),
                    col("__secret", "text", false, None),
                    col("__dunder__", "int4", false, None),
                ],
                false,
            ),
            table(
                "public",
                "places",
                vec![
                    col("id", "int4", false, Some(1)),
                    col("loc", "point", false, None),
                    col("span", "int4range", true, None),
                    col("iv", "int2vector", false, None),
                    col("from", "text", false, None),
                    col("order id", "int4", true, None),
                ],
                false,
            ),
            // One column of every batch frame type (`FrameType::spec`), so `walle.testing`'s
            // parity test covers each (the SDK's `test_generated_stubs.py`).
            table("public", "kinds", every_frame_type(), false),
        ]
    }

    /// A key column, then one column per [`FrameType`] variant.
    fn every_frame_type() -> Vec<Column> {
        let numeric = |name: &str, typmod: i64| Column {
            source: serde_json::json!({ "typmod": typmod }),
            ..col(name, "numeric", true, None)
        };
        vec![
            col("id", "int8", false, Some(1)),
            col("flag", "bool", true, None),
            col("ratio", "float8", true, None),
            numeric("price", ((10 << 16) | 2) + 4),
            numeric("amount", -1),
            col("label", "text", true, None),
            col("blob", "bytea", true, None),
            col("doc", "jsonb", true, None),
            col("ref", "uuid", true, None),
            col("seen", "timestamp", true, None),
            col("at", "timestamptz", true, None),
            col("day", "date", true, None),
            col("opens", "time", true, None),
            col("opens_tz", "timetz", true, None),
            col("extra", "computed", true, None),
            col("tags", "_int4", true, None),
        ]
    }

    /// The golden module covers every [`FrameType`] variant (the match has no wildcard: a new
    /// variant must be added to `every_frame_type` too).
    #[test]
    fn stubs_golden_covers_every_frame_type() {
        let covered: Vec<FrameType> = every_frame_type().iter().map(FrameType::of).collect();
        let variant = |t: &FrameType| match t {
            FrameType::Bool => 0,
            FrameType::Int => 1,
            FrameType::Float => 2,
            FrameType::Decimal(_) => 3,
            FrameType::DecimalText => 4,
            FrameType::Text => 5,
            FrameType::Bytes => 6,
            FrameType::Json => 7,
            FrameType::Uuid => 8,
            FrameType::Timestamp => 9,
            FrameType::TimestampTz => 10,
            FrameType::Date => 11,
            FrameType::Time => 12,
            FrameType::TimeTz => 13,
            FrameType::Wire => 14,
            FrameType::List(_) => 15,
        };
        let mut seen: Vec<i32> = covered.iter().map(variant).collect();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen, (0..16).collect::<Vec<_>>());
    }

    /// R28: a column's frame type comes from its schema entry alone; a numeric's scale from its
    /// typmod, an unconstrained or wider one is exact text, untyped columns the wire fallback.
    #[test]
    fn stubs_frame_types() {
        let typmod = |p: i64, s: i64| serde_json::json!({ "typmod": ((p << 16) | s) + 4 });
        let with = |type_name: &str, source: serde_json::Value| Column {
            source,
            ..col("c", type_name, true, None)
        };
        let spec = |c: Column| FrameType::of(&c).spec();
        assert_eq!(spec(with("numeric", typmod(12, 2))), "decimal:2");
        assert_eq!(spec(with("numeric", typmod(38, 0))), "decimal:0");
        assert_eq!(spec(with("numeric", typmod(39, 2))), "decimal_text");
        assert_eq!(
            spec(with("numeric", serde_json::json!({ "typmod": -1 }))),
            "decimal_text"
        );
        assert_eq!(spec(with("numeric", serde_json::json!({}))), "decimal_text");
        // Postgres 15's negative scale: exact text.
        assert_eq!(spec(with("numeric", typmod(5, 0x7ff))), "decimal_text");
        assert_eq!(spec(with("_numeric", typmod(10, 3))), "list:decimal:3");
        assert_eq!(spec(col("c", "_int4", true, None)), "list:int");
        assert_eq!(spec(col("c", "timestamptz", true, None)), "timestamp_tz");
        assert_eq!(spec(col("c", "mood", true, None)), "text");
        assert_eq!(spec(col("c", "_mood", true, None)), "list:text");
        for untyped in ["computed", "unknown", "array", "null"] {
            assert_eq!(spec(col("c", untyped, true, None)), "wire");
        }
    }

    const GOLDEN: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/golden/walle_types/shop.py"
    );

    /// The golden module, the types of a source `shop` (`walle_types.shop`, R30), which the
    /// SDK's ty test (`just sdk-check`) type-checks against user code. `WALLE_BLESS_STUBS=1`
    /// rewrites it; otherwise a stale file fails.
    #[test]
    fn stubs_golden_module() {
        let generated = module_of(&golden_tables());
        if std::env::var_os("WALLE_BLESS_STUBS").is_some_and(|v| v == "1") {
            std::fs::create_dir_all(std::path::Path::new(GOLDEN).parent().unwrap()).unwrap();
            std::fs::write(GOLDEN, &generated).unwrap();
        }
        let golden =
            std::fs::read_to_string(GOLDEN).expect("the golden module (WALLE_BLESS_STUBS=1)");
        assert_eq!(
            generated, golden,
            "{GOLDEN} is stale: rerun with WALLE_BLESS_STUBS=1"
        );
    }

    #[test]
    fn stubs_orders_types() {
        let module = module_of(&[orders()]);
        for line in [
            "class Orders(_TypedDict):",
            "    id: int\n",
            "    total: _Decimal\n",
            "    note: str\n",
            "    comment: str | None\n",
            "    created_at: _datetime | _Infinity\n",
            "    payload: _Json | _JsonNull\n",
            "    ref: _UUID\n",
            "    tags: list[int | None] | None\n",
            "class OrdersKey(_TypedDict):",
            "class OrdersUpdate(_TypedDict):",
            "    note: str | _Unchanged\n",
            "    comment: str | None | _Unchanged\n",
            "    payload: _Json | _JsonNull | _Unchanged\n",
            "    tags: list[int | None] | None | _Unchanged\n",
            "type OrdersChange = (\n    _Insert[Orders, OrdersKey]\n    | _Read[Orders, OrdersKey]\n    \
             | _Update[OrdersUpdate, OrdersKey, OrdersKey]\n    | _Delete[OrdersKey, OrdersKey]\n)\n",
        ] {
            assert!(module.contains(line), "{line:?} missing from:\n{module}");
        }
        // Fixed-length columns are never unchanged TOAST values.
        let update = module.split("class OrdersUpdate").nth(1).unwrap();
        for line in [
            "    id: int\n",
            "    created_at: _datetime | _Infinity\n",
            "    ref: _UUID\n",
        ] {
            assert!(update.contains(line), "{line:?} in:\n{update}");
        }
        let key = module.split("class OrdersKey").nth(1).unwrap();
        let key = key.split("class ").next().unwrap();
        assert!(
            key.contains("    id: int\n") && !key.contains("total"),
            "{key}"
        );
    }

    #[test]
    fn stubs_full_identity_before_is_the_row() {
        let mut events = orders();
        events.full_identity = true;
        let module = module_of(&[events]);
        assert!(
            module.contains("| _Update[OrdersUpdate, OrdersKey, Orders]\n")
                && module.contains("| _Delete[OrdersKey, Orders]\n"),
            "{module}"
        );
    }

    /// R30: tables of one source that take one Python name are refused, naming both. Nothing is
    /// renamed.
    #[test]
    fn stubs_collisions_are_refused() {
        let id = || vec![col("id", "int4", false, Some(1))];
        for (tables, error) in [
            (
                vec![
                    table("a_b", "c", id(), false),
                    table("a", "b_c", id(), false),
                ],
                "tables a.b_c and a_b.c both take the Python type name ABC in walle_types; \
                 rename one of them or leave one out of the pipeline's tables",
            ),
            (
                vec![
                    table("public", "orders_key", id(), false),
                    table("public", "orders", id(), false),
                ],
                "tables public.orders and public.orders_key both take the Python type name \
                 OrdersKey in walle_types; rename one of them or leave one out of the pipeline's \
                 tables",
            ),
            // R31's keyword escape: `none` is `None_`, and so is `none_` (`_` splits words).
            (
                vec![
                    table("public", "none_", id(), false),
                    table("public", "none", id(), false),
                ],
                "tables public.none and public.none_ both take the Python type name None_ in \
                 walle_types; rename one of them or leave one out of the pipeline's tables",
            ),
        ] {
            assert_eq!(generate(&tables), Err(error.to_owned()));
        }
        // Without the other table, each is fine: names never depend on the selection.
        assert!(module_of(&[table("a", "b_c", id(), false)]).contains("class ABC(_TypedDict):"));
    }

    /// R31: the module's own names are private aliases, so tables named like them generate
    /// (and a keyword is escaped); a field may be named like an SDK class too.
    #[test]
    fn stubs_tables_named_like_the_module_s_names() {
        let id = || {
            vec![
                col("id", "int4", false, Some(1)),
                col("Decimal", "numeric", true, None),
            ]
        };
        let module = module_of(&[
            table("public", "update", id(), false),
            table("public", "read", id(), false),
            table("public", "json", id(), false),
            table("public", "none", id(), false),
            table("public", "typed_dict", id(), false),
        ]);
        for line in [
            "from decimal import Decimal as _Decimal\n",
            "from typing import TypedDict as _TypedDict\n",
            "from walle import Delete as _Delete, Insert as _Insert, Read as _Read, \
             Unchanged as _Unchanged, Update as _Update\n",
            "class Update(_TypedDict):",
            "class Read(_TypedDict):",
            "class Json(_TypedDict):",
            "class None_(_TypedDict):",
            "class TypedDict(_TypedDict):",
            "    Decimal: _Decimal | None\n",
            "    Decimal: _Decimal | None | _Unchanged\n",
            "    _Insert[Update, UpdateKey]\n",
            "    | _Update[UpdateUpdate, UpdateKey, UpdateKey]\n",
            "type None_Change = (\n",
        ] {
            assert!(module.contains(line), "{line:?} missing from:\n{module}");
        }
    }

    #[test]
    fn stubs_private_aliases() {
        assert_eq!(private("Decimal | None"), "_Decimal | None");
        assert_eq!(private("list[Json | JsonNull]"), "list[_Json | _JsonNull]");
        assert_eq!(private("datetime | Infinity"), "_datetime | _Infinity");
        assert_eq!(private("int | Unchanged"), "int | _Unchanged");
        assert!(!plain_field("_Decimal"));
        assert!(plain_field("Decimal"));
        assert!(plain_field("date"));
        assert!(!plain_field("int"));
    }

    #[test]
    fn stubs_module_names() {
        for (id, module) in [
            ("pg", "walle_types.pg"),
            ("pg-main", "walle_types.pg_main"),
            ("2nd", "walle_types._2nd"),
            ("", "walle_types._"),
            ("class", "walle_types.class_"),
            ("ñ", "walle_types._"),
        ] {
            assert_eq!(module_name(id), module, "{id:?}");
        }
    }

    #[test]
    fn stubs_tables_map_names_to_tables() {
        let id = || vec![col("id", "int4", false, Some(1))];
        let module = module_of(&[
            table("sales", "orders", id(), false),
            table("public", "orders", id(), false),
            table("public", "say \"hi\"", id(), true),
        ]);
        assert!(
            module.contains(
                "\n__walle_tables__: dict[str, tuple[str, bool]] = {\n    \"Orders\": (\"public.orders\", False),\n    \
                 \"SayHi\": (\"public.say \\\"hi\\\"\", True),\n    \"SalesOrders\": (\"sales.orders\", False),\n}\n"
            ),
            "{module}"
        );
        assert!(
            module_of(&[]).contains("\n__walle_tables__: dict[str, tuple[str, bool]] = {}\n"),
            "{}",
            module_of(&[])
        );
    }

    /// A NOT NULL json column cannot be SQL NULL: `JsonValue` has no top-level `None` (R16).
    #[test]
    fn stubs_json_columns() {
        let module = module_of(&[table(
            "public",
            "docs",
            vec![
                col("id", "int4", false, Some(1)),
                col("strict", "jsonb", false, None),
                col("loose", "json", true, None),
                col("many", "_jsonb", false, None),
            ],
            false,
        )]);
        for line in [
            "from walle.values import Json as _Json, JsonNull as _JsonNull, JsonValue as _JsonValue\n",
            "    strict: _JsonValue | _JsonNull\n",
            "    loose: _Json | _JsonNull\n",
            "    many: list[_Json | _JsonNull]\n",
        ] {
            assert!(module.contains(line), "{line:?} missing from:\n{module}");
        }
    }

    #[test]
    fn stubs_unmodelled_types_are_str() {
        let module = module_of(&[table(
            "public",
            "places",
            vec![
                col("id", "int4", false, Some(1)),
                col("iv", "int2vector", true, None),
                col("procs", "_regproc", false, None),
                col("mood", "mood", false, None),
                col("email", "citext", true, None),
                col("computed", "computed", true, None),
            ],
            false,
        )]);
        for line in [
            "    iv: str | None\n",
            "    procs: list[str | None]\n",
            "    mood: str\n",
            "    email: str | None\n",
            "    computed: object\n",
        ] {
            assert!(module.contains(line), "{line:?} missing from:\n{module}");
        }
        assert!(!module.contains("typed `object`"), "{module}");
    }

    /// Built-in types etl's text codec has no arm for arrive as their text output.
    #[test]
    fn stubs_text_output_types_are_str() {
        let module = module_of(&[table(
            "public",
            "geo",
            vec![
                col("id", "int4", false, Some(1)),
                col("p", "point", false, None),
                col("r", "tstzrange", true, None),
                col("m", "datemultirange", false, None),
                col("v", "tsvector", false, None),
                col("l", "pg_lsn", false, None),
                col("ps", "_point", false, None),
                col("bs", "_box", false, None),
            ],
            false,
        )]);
        for line in [
            "    p: str\n",
            "    r: str | None\n",
            "    m: str\n",
            "    v: str\n",
            "    l: str\n",
            "    ps: list[str | None]\n",
            "    bs: list[str | None]\n",
        ] {
            assert!(module.contains(line), "{line:?} missing from:\n{module}");
        }
        assert!(!module.contains("object"), "{module}");
        // Fixed-length ones are never unchanged TOAST values; varlena ones may be.
        let update = module.split("class GeoUpdate").nth(1).unwrap();
        for line in [
            "    p: str\n",
            "    l: str\n",
            "    v: str | _Unchanged\n",
            "    m: str | _Unchanged\n",
        ] {
            assert!(update.contains(line), "{line:?} in:\n{update}");
        }
    }

    #[test]
    fn stubs_private_names_are_not_class_fields() {
        assert!(!plain_field("__secret"));
        assert!(plain_field("__dunder__"));
        assert!(plain_field("_one"));
        // Python mangles neither a dunder nor `__` itself.
        assert!(plain_field("__"));
    }

    #[test]
    fn stubs_class_names() {
        for (namespace, table, name) in [
            ("public", "orders", "Orders"),
            ("sales", "orders", "SalesOrders"),
            ("public", "order_items", "OrderItems"),
            ("public", "orderItems", "OrderItems"),
            ("public", "2024 sales", "T2024Sales"),
            ("public", "ñ", "Table"),
        ] {
            let stub = self::table(namespace, table, vec![], false);
            assert_eq!(
                class_names(&[stub]),
                Ok(vec![name.to_owned()]),
                "{namespace}.{table}"
            );
        }
        // R31: keywords are escaped, deterministically.
        for (table, name) in [("none", "None_"), ("true", "True_"), ("false", "False_")] {
            let stub = self::table("public", table, vec![], false);
            assert_eq!(class_names(&[stub]), Ok(vec![name.to_owned()]), "{table}");
        }
    }

    #[test]
    fn stubs_odd_column_names_use_the_functional_form() {
        let module = module_of(&[table(
            "public",
            "t",
            vec![
                col("from", "text", false, None),
                col("a\"b\\c", "int4", false, Some(1)),
            ],
            false,
        )]);
        for line in [
            "T = _TypedDict(\"T\", {\"from\": str, \"a\\\"b\\\\c\": int})\n",
            "TKey = _TypedDict(\"TKey\", {\"a\\\"b\\\\c\": int})\n",
            "TUpdate = _TypedDict(\"TUpdate\", {\"from\": str | _Unchanged, \"a\\\"b\\\\c\": int})\n",
        ] {
            assert!(module.contains(line), "{line:?} missing from:\n{module}");
        }
    }
}
