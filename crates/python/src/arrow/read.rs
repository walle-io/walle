//! Reading the frame a batch function returns, with the R14 checks.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, DecimalType, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use bytes::Bytes;
use walle_core::schema::TableSchema;
use walle_core::{Change, Op, Row, Value};

use super::{
    CLEARED, DAY_MICROS, Frame, InputRow, Kind, MAX_OFFSET_SECS, META, OP, ROW, SPECIAL, UNCHANGED,
    kinds, normalized, op_name, parse_uuid, plain_decimal,
};
use crate::convert::{self, Plan};

/// Whether `dt` is a dtype `kind`'s cells may come back as (Polars returns views and large
/// offsets); `Null` holds only nulls, so it fits any kind.
///
/// `lenient`: the column held the Null dtype somewhere, which crossed as Boolean (see
/// [`from_frame`]), so a Boolean there holds only nulls and fits any kind.
fn matches(dt: &DataType, kind: &Kind, lenient: bool) -> bool {
    match (dt, kind) {
        (DataType::Null, _) => true,
        (DataType::Boolean, _) if lenient => true,
        (DataType::Boolean, Kind::Bool)
        | (DataType::Int64, Kind::Int)
        | (DataType::Float64, Kind::Float)
        | (DataType::Decimal128(..), Kind::Decimal(_))
        | (DataType::Timestamp(TimeUnit::Microsecond, None), Kind::Timestamp)
        | (DataType::Timestamp(TimeUnit::Microsecond, Some(_)), Kind::TimestampTz)
        | (DataType::Date32, Kind::Date)
        | (DataType::Time64(_), Kind::Time) => true,
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, k) => {
            matches!(
                k,
                Kind::Text | Kind::Json | Kind::Uuid | Kind::DecimalText | Kind::Wire
            )
        }
        (DataType::Binary | DataType::LargeBinary | DataType::BinaryView, k) => *k == Kind::Bytes,
        (DataType::Struct(fields), Kind::TimeTz) => {
            fields.len() == 2
                && fields[0].name() == "time"
                && matches!(fields[0].data_type(), DataType::Time64(_))
                && fields[1].name() == "offset_secs"
                && *fields[1].data_type() == DataType::Int32
        }
        (DataType::List(f) | DataType::LargeList(f), Kind::List(inner)) => {
            matches(f.data_type(), inner, lenient)
        }
        _ => false,
    }
}

/// The kind of a column new in the output (or untyped and null everywhere in the input), by its
/// dtype; `None` for a dtype walle cannot deliver.
fn kind_of_type(dt: &DataType, lenient: bool) -> Option<Kind> {
    Some(match dt {
        DataType::Null => Kind::Null,
        DataType::Boolean if lenient => Kind::Null,
        DataType::Boolean => Kind::Bool,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Kind::Int,
        DataType::Float32 | DataType::Float64 => Kind::Float,
        DataType::Decimal128(_, s) => Kind::Decimal(*s),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Kind::Text,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Kind::Bytes,
        DataType::Timestamp(_, None) => Kind::Timestamp,
        DataType::Timestamp(_, Some(_)) => Kind::TimestampTz,
        DataType::Date32 => Kind::Date,
        DataType::Time32(_) | DataType::Time64(_) => Kind::Time,
        DataType::List(f) | DataType::LargeList(f) => {
            Kind::List(Box::new(kind_of_type(f.data_type(), lenient)?))
        }
        _ => return None,
    })
}

/// A string cell of any Utf8 layout.
fn string(array: &dyn Array, i: usize) -> Option<&str> {
    match array.data_type() {
        DataType::Utf8 => Some(array.as_string::<i32>().value(i)),
        DataType::LargeUtf8 => Some(array.as_string::<i64>().value(i)),
        DataType::Utf8View => Some(array.as_string_view().value(i)),
        _ => None,
    }
}

/// An integer cell of any integer type.
fn integer(array: &dyn Array, i: usize) -> Option<i128> {
    Some(match array.data_type() {
        DataType::Int8 => array.as_primitive::<Int8Type>().value(i).into(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(i).into(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(i).into(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(i).into(),
        DataType::UInt8 => array.as_primitive::<UInt8Type>().value(i).into(),
        DataType::UInt16 => array.as_primitive::<UInt16Type>().value(i).into(),
        DataType::UInt32 => array.as_primitive::<UInt32Type>().value(i).into(),
        DataType::UInt64 => array.as_primitive::<UInt64Type>().value(i).into(),
        _ => return None,
    })
}

/// A time cell as microseconds since midnight.
fn time_micros(array: &dyn Array, i: usize, column: &str) -> Result<i64, String> {
    let micros = match array.data_type() {
        DataType::Time64(TimeUnit::Nanosecond) => {
            let ns = array.as_primitive::<Time64NanosecondType>().value(i);
            if ns % 1000 != 0 {
                return Err(format!(
                    "column {column}: a time with sub-microsecond precision"
                ));
            }
            ns / 1000
        }
        DataType::Time64(_) => array.as_primitive::<Time64MicrosecondType>().value(i),
        DataType::Time32(TimeUnit::Second) => {
            i64::from(array.as_primitive::<Time32SecondType>().value(i)) * 1_000_000
        }
        DataType::Time32(_) => {
            i64::from(array.as_primitive::<Time32MillisecondType>().value(i)) * 1000
        }
        other => return Err(format!("column {column}: {other} is not a time")),
    };
    match (0..DAY_MICROS).contains(&micros) {
        true => Ok(micros),
        false => Err(format!("column {column}: time out of range")),
    }
}

/// The non-null cell `i` of `array` as a value of `kind`. `hint` is the input's value at the
/// same place, if any: a JSON text equal to its text, or a decimal equal to it, is that value
/// exactly (JSON floats are not parsed back bit for bit, and a decimal keeps its own scale).
fn read(
    array: &dyn Array,
    i: usize,
    kind: &Kind,
    column: &str,
    hint: Option<&Value>,
) -> Result<Value, String> {
    let bad = || format!("column {column}: cannot read a {} cell", array.data_type());
    Ok(match kind {
        _ if *array.data_type() == DataType::Null => Value::Null,
        Kind::Null => Value::Null,
        Kind::Bool => Value::Bool(array.as_boolean_opt().ok_or_else(bad)?.value(i)),
        Kind::Int => Value::Int(
            integer(array, i)
                .ok_or_else(bad)?
                .try_into()
                .map_err(|_| format!("column {column}: int out of the 64-bit range"))?,
        ),
        Kind::Float => Value::Float(match array.data_type() {
            DataType::Float32 => f64::from(array.as_primitive::<Float32Type>().value(i)),
            DataType::Float64 => array.as_primitive::<Float64Type>().value(i),
            _ => return Err(bad()),
        }),
        Kind::Decimal(_) => match array.data_type() {
            DataType::Decimal128(p, s) => {
                let text = Decimal128Type::format_decimal(
                    array.as_primitive::<Decimal128Type>().value(i),
                    *p,
                    *s,
                );
                match hint {
                    Some(Value::Decimal(was)) if normalized(was) == normalized(&text) => {
                        Value::Decimal(was.clone())
                    }
                    _ => Value::Decimal(text),
                }
            }
            _ => return Err(bad()),
        },
        Kind::Text => Value::Text(string(array, i).ok_or_else(bad)?.to_owned()),
        Kind::DecimalText => {
            let text = string(array, i).ok_or_else(bad)?;
            if !plain_decimal(text) {
                return Err(format!(
                    "column {column}: not a decimal in plain notation (NaN and infinities are \
                     specials)"
                ));
            }
            Value::Decimal(text.to_owned())
        }
        Kind::Wire => {
            let text = string(array, i).ok_or_else(bad)?;
            match hint {
                Some(was) if serde_json::to_string(was).is_ok_and(|t| t == text) => was.clone(),
                _ => serde_json::from_str(text)
                    .map_err(|_| format!("column {column}: not a payload v1 typed value"))?,
            }
        }
        Kind::Json => {
            let text = string(array, i).ok_or_else(bad)?;
            match hint {
                Some(Value::Json(was)) if serde_json::to_string(was).is_ok_and(|t| t == text) => {
                    Value::Json(was.clone())
                }
                _ => Value::Json(
                    serde_json::from_str(text)
                        .map_err(|_| format!("column {column}: not JSON text"))?,
                ),
            }
        }
        Kind::Uuid => Value::Uuid(
            parse_uuid(&string(array, i).ok_or_else(bad)?.to_ascii_lowercase())
                .ok_or_else(|| format!("column {column}: not a hyphenated UUID"))?,
        ),
        Kind::Bytes => Value::Bytes(Bytes::copy_from_slice(match array.data_type() {
            DataType::Binary => array.as_binary::<i32>().value(i),
            DataType::LargeBinary => array.as_binary::<i64>().value(i),
            DataType::BinaryView => array.as_binary_view().value(i),
            _ => return Err(bad()),
        })),
        Kind::Timestamp | Kind::TimestampTz => {
            let micros = match array.data_type() {
                DataType::Timestamp(TimeUnit::Second, _) => array
                    .as_primitive::<TimestampSecondType>()
                    .value(i)
                    .checked_mul(1_000_000),
                DataType::Timestamp(TimeUnit::Millisecond, _) => array
                    .as_primitive::<TimestampMillisecondType>()
                    .value(i)
                    .checked_mul(1000),
                DataType::Timestamp(TimeUnit::Microsecond, _) => {
                    Some(array.as_primitive::<TimestampMicrosecondType>().value(i))
                }
                DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                    let ns = array.as_primitive::<TimestampNanosecondType>().value(i);
                    if ns % 1000 != 0 {
                        return Err(format!(
                            "column {column}: a timestamp with sub-microsecond precision"
                        ));
                    }
                    Some(ns / 1000)
                }
                _ => return Err(bad()),
            };
            // The extremes are walle's ±infinity: a cell never becomes one (R24).
            let micros = micros
                .filter(|m| *m != i64::MAX && *m != i64::MIN)
                .ok_or_else(|| format!("column {column}: timestamp out of range"))?;
            match kind {
                Kind::TimestampTz => Value::TimestampTz(micros),
                _ => Value::Timestamp(micros),
            }
        }
        Kind::Date => {
            let days = array
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(bad)?
                .value(i);
            if days == i32::MAX || days == i32::MIN {
                return Err(format!("column {column}: date out of range"));
            }
            Value::Date(days)
        }
        Kind::Time => Value::Time(time_micros(array, i, column)?),
        Kind::TimeTz => {
            let parts = array.as_struct_opt().ok_or_else(bad)?;
            let (time, offset) = (parts.column(0), parts.column(1));
            if time.is_null(i) || offset.is_null(i) {
                return Err(format!("column {column}: a time_tz with a null part"));
            }
            let offset_secs = array_i32(offset, i).ok_or_else(bad)?;
            if offset_secs.abs() > MAX_OFFSET_SECS {
                return Err(format!(
                    "column {column}: a time zone offset must be within ±15:59:59"
                ));
            }
            Value::TimeTz {
                micros: time_micros(time, i, column)?,
                offset_secs,
            }
        }
        Kind::List(inner) => {
            let items = match array.data_type() {
                DataType::List(_) => array.as_list::<i32>().value(i),
                DataType::LargeList(_) => array.as_list::<i64>().value(i),
                _ => return Err(bad()),
            };
            let hints = match hint {
                Some(Value::Array(hints)) => hints.as_slice(),
                _ => &[],
            };
            let mut values = Vec::with_capacity(items.len());
            for j in 0..items.len() {
                values.push(match items.is_null(j) {
                    true => Value::Null,
                    false => read(&items, j, inner, column, hints.get(j))?,
                });
            }
            Value::Array(values)
        }
    })
}

fn array_i32(array: &dyn Array, i: usize) -> Option<i32> {
    integer(array, i).and_then(|v| i32::try_from(v).ok())
}

/// A list-of-strings cell (`_walle_unchanged`); `None` when the cell is null.
fn strings(array: &dyn Array, i: usize) -> Result<Option<Vec<String>>, String> {
    if array.is_null(i) {
        return Ok(None);
    }
    let items = match array.data_type() {
        DataType::List(_) => array.as_list::<i32>().value(i),
        DataType::LargeList(_) => array.as_list::<i64>().value(i),
        _ => return Err(format!("{UNCHANGED} must be a list of strings")),
    };
    let mut out = Vec::with_capacity(items.len());
    for j in 0..items.len() {
        if items.is_null(j) {
            return Err(format!("{UNCHANGED} holds a null name"));
        }
        out.push(
            string(&items, j)
                .ok_or_else(|| format!("{UNCHANGED} must be a list of strings"))?
                .to_owned(),
        );
    }
    Ok(Some(out))
}

/// A `_walle_special` cell; `None` when the cell is null.
fn special_entries(array: &dyn Array, i: usize) -> Result<Option<Vec<(String, String)>>, String> {
    if array.is_null(i) {
        return Ok(None);
    }
    let bad = || format!("{SPECIAL} must be a list of {{column, value}} structs");
    let items = match array.data_type() {
        DataType::List(_) => array.as_list::<i32>().value(i),
        DataType::LargeList(_) => array.as_list::<i64>().value(i),
        _ => return Err(bad()),
    };
    if items.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let entries = items.as_struct_opt().ok_or_else(bad)?;
    let (Some(column), Some(value)) = (
        entries.column_by_name("column"),
        entries.column_by_name("value"),
    ) else {
        return Err(bad());
    };
    let mut out = Vec::with_capacity(items.len());
    for j in 0..items.len() {
        if entries.is_null(j) || column.is_null(j) || value.is_null(j) {
            return Err(format!("{SPECIAL} holds a null entry"));
        }
        out.push((
            string(column, j).ok_or_else(bad)?.to_owned(),
            string(value, j).ok_or_else(bad)?.to_owned(),
        ));
    }
    Ok(Some(out))
}

/// The plan of an output's column names: the derived schema, key and checks ([`Plan`]).
pub(crate) type PlanFor<'a> = dyn FnMut(&[String]) -> Result<Arc<Plan>, String> + 'a;

/// One output column: its index in the frame, and its kind.
struct OutColumn {
    index: usize,
    kind: Kind,
    /// Its table column, when it is one.
    source: Option<usize>,
}

/// What the function's frame became, per input: its outputs (in frame order) or why it alone
/// failed.
pub(crate) type PerInput = Vec<Result<Vec<Change>, String>>;

/// The function's frame (`out_schema`, `batches`) back to per-input outputs, each checked (R14).
/// Inputs that failed before the call keep their error; the rest get their rows in frame order,
/// re-sorted stably by `_walle_row` (P4a): duplicates are a fan-out, no row filters the input. A
/// frame whose layout is broken fails every input of it. `nulled`: the columns whose dtype held
/// Null, cast to Boolean before the frame crossed (arrow-rs cannot import Polars' Null arrays).
///
/// `Err`: a row cannot be traced to its input (a null, negative or out-of-range `_walle_row`).
/// That is row data, so the caller bisects it like an exception (R27).
pub(crate) fn from_frame(
    out_schema: &SchemaRef,
    batches: &[RecordBatch],
    nulled: &[String],
    frame: &Frame,
    changes: &[Change],
    schema: &Arc<TableSchema>,
    plan_for: &mut PlanFor<'_>,
) -> Result<PerInput, String> {
    let mut results: PerInput = frame
        .inputs
        .iter()
        .map(|r| match r {
            Ok(_) => Ok(Vec::new()),
            Err(e) => Err(e.clone()),
        })
        .collect();
    let fail_all = |results: &mut PerInput, message: String| {
        for &i in &frame.rows {
            results[i] = Err(message.clone());
        }
    };
    let layout = match layout(out_schema, nulled, &frame.kinds, schema) {
        Ok(layout) => layout,
        Err(message) => {
            fail_all(&mut results, message);
            return Ok(results);
        }
    };
    let names = layout.names(out_schema);
    let plan = match changes
        .iter()
        .any(|c| c.op != Op::Delete)
        .then(|| plan_for(&names))
        .transpose()
    {
        Ok(plan) => plan,
        Err(message) => {
            fail_all(&mut results, message);
            return Ok(results);
        }
    };
    for batch in batches {
        let rows = batch.column(layout.row);
        for r in 0..batch.num_rows() {
            let position = match rows.is_null(r) {
                true => None,
                false => integer(rows.as_ref(), r),
            };
            let Some(&input) = position
                .and_then(|p| usize::try_from(p).ok())
                .and_then(|p| frame.rows.get(p))
            else {
                return Err(format!(
                    "an output row has {ROW} {}, expected an input position in [0, {})",
                    position.map_or("null".to_owned(), |p| p.to_string()),
                    frame.rows.len()
                ));
            };
            let Ok(outputs) = &mut results[input] else {
                continue;
            };
            let row = frame.inputs[input].as_ref().expect("a framed input");
            match output(
                batch,
                r,
                &layout,
                &names,
                plan.as_deref(),
                &changes[input],
                row,
                schema,
            ) {
                Ok(change) => outputs.push(change),
                Err(message) => results[input] = Err(message),
            }
        }
    }
    Ok(results)
}

/// The load-time check of a function's output layout (P5, R28): `out_schema` (the dry run's
/// `collect_schema()`, through Arrow) keeps the meta columns, each table column of its frame
/// dtype, each new column of a dtype walle delivers, and every key column.
pub(crate) fn check_layout(
    out_schema: &SchemaRef,
    nulled: &[String],
    schema: &Arc<TableSchema>,
) -> Result<(), String> {
    let layout = layout(out_schema, nulled, &kinds(schema), schema)?;
    Plan::build(schema, &layout.names(out_schema)).map(|_| ())
}

/// Where the meta columns are, and the output's other columns.
struct Layout {
    row: usize,
    op: usize,
    unchanged: usize,
    special: usize,
    columns: Vec<OutColumn>,
}

impl Layout {
    /// The output's columns' names, in order.
    fn names(&self, out: &SchemaRef) -> Vec<String> {
        self.columns
            .iter()
            .map(|c| out.field(c.index).name().clone())
            .collect()
    }
}

/// The output frame's layout, checked: the meta columns kept, each table column of its frame
/// dtype (`kinds`, R28), each new column of a dtype walle delivers.
fn layout(
    out: &SchemaRef,
    nulled: &[String],
    kinds: &[Kind],
    schema: &TableSchema,
) -> Result<Layout, String> {
    let find = |name: &str| {
        out.index_of(name)
            .map_err(|_| format!("the function dropped the {name} column"))
    };
    let layout_row = find(ROW)?;
    if integer_type(out.field(layout_row).data_type()).is_none() {
        return Err(format!("{ROW} must stay an integer column"));
    }
    let op = find(OP)?;
    let unchanged = find(UNCHANGED)?;
    let special = find(SPECIAL)?;
    let mut columns = Vec::new();
    let mut seen = HashMap::new();
    for (index, field) in out.fields().iter().enumerate() {
        if META.contains(&field.name().as_str()) {
            continue;
        }
        if seen.insert(field.name().clone(), index).is_some() {
            return Err(format!("the output has two columns {}", field.name()));
        }
        let source = schema.columns.iter().position(|c| c.name == *field.name());
        let lenient = nulled.contains(field.name());
        let kind = match source {
            None => kind_of_type(field.data_type(), lenient).ok_or_else(|| {
                format!(
                    "column {} has the dtype {}, which walle cannot deliver",
                    field.name(),
                    field.data_type()
                )
            })?,
            Some(j) => {
                let kind = &kinds[j];
                if !matches(field.data_type(), kind, lenient) {
                    return Err(format!(
                        "column {} is {}, expected {} (its P12 dtype)",
                        field.name(),
                        field.data_type(),
                        kind.data_type()
                    ));
                }
                kind.clone()
            }
        };
        columns.push(OutColumn {
            index,
            kind,
            source,
        });
    }
    Ok(Layout {
        row: layout_row,
        op,
        unchanged,
        special,
        columns,
    })
}

fn integer_type(dt: &DataType) -> Option<()> {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
    .then_some(())
}

/// One output row of `change` (R14), its `_walle_unchanged` and `_walle_special` cells applied.
#[allow(clippy::too_many_arguments)]
fn output(
    batch: &RecordBatch,
    r: usize,
    layout: &Layout,
    names: &[String],
    plan: Option<&Plan>,
    change: &Change,
    input: &InputRow,
    schema: &Arc<TableSchema>,
) -> Result<Change, String> {
    let op = batch.column(layout.op);
    let op = match op.is_null(r) {
        true => None,
        false => string(op.as_ref(), r),
    };
    if op != Some(op_name(change.op)) {
        return Err(format!(
            "{OP} changed from {} to {}; a batch function cannot change the op",
            op_name(change.op),
            op.unwrap_or("null")
        ));
    }
    if change.op == Op::Delete {
        // A delete passes through as it is.
        let mut out = change.clone();
        out.schema = Some(Arc::clone(schema));
        return Ok(out);
    }
    let plan = plan.expect("a plan for a non-delete");
    let unchanged = strings(batch.column(layout.unchanged).as_ref(), r)?.ok_or_else(|| {
        format!("{UNCHANGED} must stay a list (a null would turn unchanged columns into nulls)")
    })?;
    let specials = special_entries(batch.column(layout.special).as_ref(), r)?
        .ok_or_else(|| format!("{SPECIAL} must stay a list"))?;
    // Each listed special must be one of the input's, or cleared through `clear_special`.
    for (column, value) in &specials {
        let held = schema
            .columns
            .iter()
            .position(|c| c.name == *column)
            .and_then(|j| input.specials.iter().find(|(c, ..)| *c == j));
        match held {
            Some((_, text, _)) if value == text || value == CLEARED => {}
            _ => {
                return Err(format!(
                    "column {column}: {SPECIAL} lists a value its input did not hold"
                ));
            }
        }
    }
    let mut values = Vec::with_capacity(layout.columns.len());
    let mut changed = Vec::with_capacity(layout.columns.len());
    let mut any_unchanged = false;
    for (i, (column, name)) in layout.columns.iter().zip(names).enumerate() {
        let array = batch.column(column.index);
        let null = array.is_null(r) || *array.data_type() == DataType::Null;
        let key = plan.key().contains(&i);
        if unchanged.iter().any(|u| u == name) {
            if !null {
                return Err(format!(
                    "column {name} is unchanged; drop it from {UNCHANGED} to set it"
                ));
            }
            if key {
                return Err(format!("key column {name} cannot be unchanged"));
            }
            if !(change.op == Op::Update && plan.toastable(i)) {
                return Err(format!(
                    "column {name}: unchanged is allowed only in an update, on a TOAST-able column"
                ));
            }
            any_unchanged = true;
            values.push(Value::Null);
            continue;
        }
        changed.push(u16::try_from(i).map_err(|_| "too many columns".to_owned())?);
        let held = column
            .source
            .and_then(|j| input.specials.iter().find(|(c, ..)| *c == j));
        if let Some((j, text, what)) = held {
            match specials.iter().find(|(c, _)| c == name).map(|(_, v)| v) {
                // Untouched: null and still listed, restored exactly (R25).
                Some(v) if v == text => {
                    if !null {
                        return Err(format!(
                            "column {name} held {what}; replace it only after \
                             walle.batch.clear_special(frame, \"{name}\")"
                        ));
                    }
                    values.push(input.values[*j].clone());
                    continue;
                }
                // Taken over through `clear_special`: read as any other cell.
                Some(_) => {}
                None => {
                    return Err(format!(
                        "column {name} held {what}, and its {SPECIAL} entry is gone; \
                         replace it only through walle.batch.clear_special"
                    ));
                }
            }
        }
        let value = match null {
            true => Value::Null,
            false => read(
                array.as_ref(),
                r,
                &column.kind,
                name,
                column.source.map(|j| &input.values[j]),
            )?,
        };
        match (&value, column.source) {
            // A wire cell may hold `{"t":"null"}`: the same checks as a null cell.
            (Value::Null, _) if key => return Err(format!("key column {name} is null")),
            (Value::Null, _) if !plan.nullable(i) => {
                return Err(format!("column {name} is not nullable, got null"));
            }
            (Value::Int(v), Some(j)) => convert::int_fits(&schema.columns[j].type_name, *v, name)?,
            _ => {}
        }
        values.push(value);
    }
    let mut out = change.clone();
    let row = Row(values);
    out.key = Row(plan.key().iter().map(|&i| row.0[i].clone()).collect());
    out.after = Some(row);
    out.changed_cols = any_unchanged.then_some(changed);
    out.before = change.before.as_ref().map(|b| plan.before(b));
    out.schema = Some(Arc::clone(&plan.schema));
    Ok(out)
}
