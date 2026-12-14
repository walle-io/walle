//! Building the frame a batch function gets.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array,
    Int64Array, ListArray, NullArray, RecordBatch, StringArray, StructArray, Time64NanosecondArray,
    TimestampMicrosecondArray, UInt32Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema};
use walle_core::schema::TableSchema;
use walle_core::{Change, Op, Row, Value};

use super::{
    DAY_MICROS, Decimal, InputRow, Kind, MAX_PRECISION, META, OP, ROW, SPECIAL, UNCHANGED, item,
    kinds, op_name, plain_decimal, special, special_fields, time_tz_fields, uuid_text,
};
use crate::convert;

/// A batch's frame, and what is needed to read the function's frame back.
#[derive(Debug)]
pub(crate) struct Frame {
    pub(crate) batch: RecordBatch,
    /// Per frame row, its input's index.
    pub(crate) rows: Vec<usize>,
    /// Per table column, its kind.
    pub(crate) kinds: Vec<Kind>,
    /// Per input: its row, or why it failed before the call.
    pub(crate) inputs: Vec<Result<InputRow, String>>,
}

/// Why a value has no cell in its frame column.
enum Misfit {
    /// A special (R24): how messages name it, and its `_walle_special` value.
    Special(&'static str, String),
    /// It cannot be put in the frame at all.
    Unfit(String),
}

/// Checks that `value` (not null) fits a cell of `kind`; `top`: a column's own value (a special
/// there is listed, inside an array it cannot be).
fn fit(kind: &Kind, value: &Value, column: &str, top: bool) -> Result<(), Misfit> {
    if let Some((what, text)) = special(kind, value) {
        return Err(match top {
            true => Misfit::Special(what, text),
            false => Misfit::Unfit(format!(
                "column {column} holds {what} in an array, which a batch frame cannot carry; \
                 use a per-change function"
            )),
        });
    }
    let fits = match (kind, value) {
        (Kind::Wire, _)
        | (Kind::Bool, Value::Bool(_))
        | (Kind::Int, Value::Int(_))
        | (Kind::Float, Value::Float(_))
        | (Kind::Text, Value::Text(_))
        | (Kind::Json, Value::Json(_))
        | (Kind::Uuid, Value::Uuid(_))
        | (Kind::Bytes, Value::Bytes(_))
        | (Kind::Timestamp, Value::Timestamp(_))
        | (Kind::TimestampTz, Value::TimestampTz(_))
        | (Kind::Date, Value::Date(_)) => true,
        (Kind::Time, Value::Time(t)) => (0..DAY_MICROS).contains(t),
        (Kind::TimeTz, Value::TimeTz { micros, .. }) => (0..DAY_MICROS).contains(micros),
        (Kind::DecimalText, Value::Decimal(t)) => plain_decimal(t),
        (Kind::Decimal(s), Value::Decimal(t)) => {
            if Decimal::parse(t).and_then(|d| d.at(*s)).is_none() {
                return Err(Misfit::Unfit(format!(
                    "column {column} holds a numeric that does not fit its type's \
                     Decimal({MAX_PRECISION}, {s}); use a per-change function"
                )));
            }
            true
        }
        (Kind::List(inner), Value::Array(items)) => {
            for item in items.iter().filter(|v| !matches!(v, Value::Null)) {
                if matches!(item, Value::Array(_)) {
                    return Err(Misfit::Unfit(format!(
                        "column {column} holds a multi-dimensional array, which a batch frame \
                         cannot carry; use a per-change function"
                    )));
                }
                fit(inner, item, column, false)?;
            }
            true
        }
        _ => false,
    };
    match fits {
        true => Ok(()),
        false => Err(Misfit::Unfit(format!(
            "column {column}: a {} value cannot go in its {} frame column",
            variant(value),
            kind.data_type()
        ))),
    }
}

/// A value's variant, for messages (never the value itself).
fn variant(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Int(_) => "int",
        Value::Float(_) => "float",
        Value::Decimal(_) => "decimal",
        Value::Text(_) => "text",
        Value::Bytes(_) => "bytes",
        Value::Json(_) => "json",
        Value::Timestamp(_) => "timestamp",
        Value::TimestampTz(_) => "timestamptz",
        Value::Date(_) => "date",
        Value::Time(_) => "time",
        Value::TimeTz { .. } => "timetz",
        Value::Uuid(_) => "uuid",
        Value::Array(_) => "array",
    }
}

/// A change's frame row and its unchanged flags, or why it has none.
type FramedRow = Result<(Vec<Value>, Vec<bool>), String>;

/// The row a change shows in the frame: an insert's, read's or update's `after` (an update's
/// unchanged TOAST columns flagged), a delete's `before`, or its key in the key columns.
fn frame_row(change: &Change, schema: &TableSchema) -> FramedRow {
    let n = schema.columns.len();
    let width = |row: &Row, what: &str| match row.0.len() == n {
        true => Ok(row.0.clone()),
        false => Err(format!(
            "the {what} has {} values for {n} columns",
            row.0.len()
        )),
    };
    match change.op {
        Op::Insert | Op::Read | Op::Update => {
            let after = change
                .after
                .as_ref()
                .ok_or("the change has no after image")?;
            let values = width(after, "after image")?;
            let mut unchanged = vec![false; n];
            if let (Op::Update, Some(changed)) = (change.op, &change.changed_cols) {
                unchanged = vec![true; n];
                for &c in changed {
                    if let Some(flag) = unchanged.get_mut(usize::from(c)) {
                        *flag = false;
                    }
                }
            }
            Ok((values, unchanged))
        }
        Op::Delete => {
            let values = match &change.before {
                Some(before) => width(before, "before image")?,
                None => {
                    let mut values = vec![Value::Null; n];
                    let keyed = convert::key_columns(schema);
                    if keyed.len() != change.key.0.len() {
                        return Err("the key does not match the key columns".to_owned());
                    }
                    for (column, value) in keyed.into_iter().zip(&change.key.0) {
                        let i = schema
                            .columns
                            .iter()
                            .position(|c| c.name == column.name)
                            .expect("a schema column");
                        values[i] = value.clone();
                    }
                    values
                }
            };
            Ok((values, vec![false; n]))
        }
        Op::Truncate | Op::Message => Err(format!(
            "a {} change has no row for a batch function",
            op_name(change.op)
        )),
    }
}

/// An input's frame row: its specials listed (`allow`) or its change failed (`reject`, R26); a
/// value no frame can hold fails it. A delete never fails: it passes through untouched, so such
/// a value is just a null cell.
fn input_row(
    change: &Change,
    framed: FramedRow,
    kinds: &[Kind],
    schema: &TableSchema,
    allow: bool,
) -> Result<InputRow, String> {
    let (values, unchanged) = framed?;
    let delete = change.op == Op::Delete;
    let mut specials = Vec::new();
    let mut blank = vec![false; values.len()];
    for (j, value) in values.iter().enumerate() {
        if unchanged[j] || matches!(value, Value::Null) {
            continue;
        }
        match fit(&kinds[j], value, &schema.columns[j].name, true) {
            Ok(()) => {}
            Err(_) if delete => blank[j] = true,
            Err(Misfit::Special(what, text)) => specials.push((j, text, what)),
            Err(Misfit::Unfit(message)) => return Err(message),
        }
    }
    if !allow && !specials.is_empty() {
        let held: Vec<String> = specials
            .iter()
            .map(|(j, _, what)| format!("column {} holds {what}", schema.columns[*j].name))
            .collect();
        return Err(format!(
            "{}; use a per-change function or set specials: allow",
            held.join(", ")
        ));
    }
    Ok(InputRow {
        values,
        unchanged,
        specials,
        blank,
    })
}

/// The frame of `changes` (all of `schema`'s table). Under `allow` a special cell is a null
/// listed in `_walle_special`; otherwise its change fails here, before the call (R26).
pub(crate) fn to_frame(changes: &[Change], schema: &TableSchema, allow: bool) -> Frame {
    let kinds = kinds(schema);
    let inputs: Vec<Result<InputRow, String>> = changes
        .iter()
        .map(|c| input_row(c, frame_row(c, schema), &kinds, schema, allow))
        .collect();
    let framed: Vec<usize> = (0..changes.len()).filter(|&i| inputs[i].is_ok()).collect();
    let row = |i: usize| inputs[i].as_ref().expect("framed");
    let mut fields = Vec::with_capacity(schema.columns.len() + META.len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.columns.len() + META.len());
    for (j, column) in schema.columns.iter().enumerate() {
        let cells: Vec<Option<&Value>> = framed
            .iter()
            .map(|&i| {
                let row = row(i);
                let hidden =
                    row.unchanged[j] || row.blank[j] || row.specials.iter().any(|(c, ..)| *c == j);
                match hidden || matches!(row.values[j], Value::Null) {
                    true => None,
                    false => Some(&row.values[j]),
                }
            })
            .collect();
        fields.push(Field::new(&column.name, kinds[j].data_type(), true));
        columns.push(build(&kinds[j], &cells));
    }
    fields.push(Field::new(ROW, DataType::UInt32, true));
    columns.push(Arc::new(UInt32Array::from_iter_values(
        (0..framed.len()).map(|i| u32::try_from(i).expect("a batch below 2^32 rows")),
    )));
    fields.push(Field::new(OP, DataType::Utf8, true));
    columns.push(Arc::new(StringArray::from_iter_values(
        framed.iter().map(|&i| op_name(changes[i].op)),
    )));
    let unchanged: Vec<Vec<&str>> = framed
        .iter()
        .map(|&i| {
            schema
                .columns
                .iter()
                .zip(&row(i).unchanged)
                .filter(|(_, u)| **u)
                .map(|(c, _)| c.name.as_str())
                .collect()
        })
        .collect();
    fields.push(Field::new(
        UNCHANGED,
        DataType::List(item(DataType::Utf8)),
        true,
    ));
    columns.push(Arc::new(string_lists(&unchanged)));
    let specials: Vec<Vec<(&str, &str)>> = framed
        .iter()
        .map(|&i| {
            row(i)
                .specials
                .iter()
                .map(|(j, text, _)| (schema.columns[*j].name.as_str(), text.as_str()))
                .collect()
        })
        .collect();
    fields.push(Field::new(
        SPECIAL,
        DataType::List(item(DataType::Struct(special_fields()))),
        true,
    ));
    columns.push(Arc::new(special_lists(&specials)));
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .expect("the frame's arrays match its schema");
    Frame {
        batch,
        rows: framed,
        kinds,
        inputs,
    }
}

/// The frame of an empty batch of `schema`'s table, for the load-time dry run.
pub(crate) fn empty_frame(schema: &TableSchema) -> RecordBatch {
    to_frame(&[], schema, true).batch
}

fn string_lists(lists: &[Vec<&str>]) -> ListArray {
    let values = StringArray::from_iter_values(lists.iter().flatten());
    ListArray::try_new(
        item(DataType::Utf8),
        OffsetBuffer::from_lengths(lists.iter().map(Vec::len)),
        Arc::new(values),
        None,
    )
    .expect("a list of strings")
}

fn special_lists(lists: &[Vec<(&str, &str)>]) -> ListArray {
    let columns = StringArray::from_iter_values(lists.iter().flatten().map(|(c, _)| *c));
    let values = StringArray::from_iter_values(lists.iter().flatten().map(|(_, v)| *v));
    let entries = StructArray::try_new_with_length(
        special_fields(),
        vec![Arc::new(columns), Arc::new(values)],
        None,
        lists.iter().map(Vec::len).sum(),
    )
    .expect("the special entries");
    ListArray::try_new(
        item(DataType::Struct(special_fields())),
        OffsetBuffer::from_lengths(lists.iter().map(Vec::len)),
        Arc::new(entries),
        None,
    )
    .expect("a list of special entries")
}

/// The array of `cells` (each fitting `kind`, `None` a null).
fn build(kind: &Kind, cells: &[Option<&Value>]) -> ArrayRef {
    fn each<T>(cells: &[Option<&Value>], f: impl Fn(&Value) -> Option<T>) -> Vec<Option<T>> {
        cells.iter().map(|c| c.and_then(&f)).collect()
    }
    match kind {
        Kind::Null => Arc::new(NullArray::new(cells.len())),
        Kind::Bool => Arc::new(BooleanArray::from(each(cells, |v| match v {
            Value::Bool(b) => Some(*b),
            _ => None,
        }))),
        Kind::Int => Arc::new(Int64Array::from(each(cells, |v| match v {
            Value::Int(i) => Some(*i),
            _ => None,
        }))),
        Kind::Float => Arc::new(Float64Array::from(each(cells, |v| match v {
            Value::Float(f) => Some(*f),
            _ => None,
        }))),
        Kind::Decimal(s) => Arc::new(
            Decimal128Array::from(each(cells, |v| match v {
                Value::Decimal(t) => Decimal::parse(t).and_then(|d| d.at(*s)),
                _ => None,
            }))
            .with_precision_and_scale(MAX_PRECISION as u8, *s)
            .expect("a valid decimal type"),
        ),
        Kind::DecimalText | Kind::Text | Kind::Json | Kind::Uuid | Kind::Wire => {
            Arc::new(StringArray::from(each(cells, |v| match (kind, v) {
                (Kind::Wire, v) => serde_json::to_string(v).ok(),
                (_, Value::Text(t) | Value::Decimal(t)) => Some(t.clone()),
                (_, Value::Json(j)) => Some(j.to_string()),
                (_, Value::Uuid(u)) => Some(uuid_text(u)),
                _ => None,
            })))
        }
        Kind::Bytes => {
            let values: Vec<Option<&[u8]>> = cells
                .iter()
                .map(|c| match c {
                    Some(Value::Bytes(b)) => Some(b.as_ref()),
                    _ => None,
                })
                .collect();
            Arc::new(BinaryArray::from_opt_vec(values))
        }
        Kind::Timestamp | Kind::TimestampTz => {
            let array = TimestampMicrosecondArray::from(each(cells, |v| match v {
                Value::Timestamp(t) | Value::TimestampTz(t) => Some(*t),
                _ => None,
            }));
            match kind {
                Kind::TimestampTz => Arc::new(array.with_timezone("UTC")),
                _ => Arc::new(array),
            }
        }
        Kind::Date => Arc::new(Date32Array::from(each(cells, |v| match v {
            Value::Date(d) => Some(*d),
            _ => None,
        }))),
        Kind::Time => Arc::new(Time64NanosecondArray::from(each(cells, |v| match v {
            Value::Time(t) => Some(t * 1000),
            _ => None,
        }))),
        Kind::TimeTz => {
            let time = Time64NanosecondArray::from(each(cells, |v| match v {
                Value::TimeTz { micros, .. } => Some(micros * 1000),
                _ => None,
            }));
            let offset = Int32Array::from(each(cells, |v| match v {
                Value::TimeTz { offset_secs, .. } => Some(*offset_secs),
                _ => None,
            }));
            let nulls = NullBuffer::from(cells.iter().map(Option::is_some).collect::<Vec<_>>());
            Arc::new(
                StructArray::try_new_with_length(
                    time_tz_fields(),
                    vec![Arc::new(time), Arc::new(offset)],
                    Some(nulls),
                    cells.len(),
                )
                .expect("a time_tz struct"),
            )
        }
        Kind::List(inner) => {
            let mut lengths = Vec::with_capacity(cells.len());
            let mut children = Vec::new();
            for cell in cells {
                match cell {
                    Some(Value::Array(items)) => {
                        lengths.push(items.len());
                        children.extend(items.iter().map(|v| match v {
                            Value::Null => None,
                            v => Some(v),
                        }));
                    }
                    _ => lengths.push(0),
                }
            }
            let nulls = NullBuffer::from(cells.iter().map(Option::is_some).collect::<Vec<_>>());
            Arc::new(
                ListArray::try_new(
                    item(inner.data_type()),
                    OffsetBuffer::from_lengths(lengths),
                    build(inner, &children),
                    Some(nulls),
                )
                .expect("a list"),
            )
        }
    }
}
