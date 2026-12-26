//! Conversions from etl replication events and cells into walle changes and values.

use bytes::Bytes;
use chrono::{Datelike, Timelike};
use etl::{
    data::{
        ArrayCell, Cell, Date, OldTableRow, PgNumeric, PgTime, PgTimeTz, TableRow, Timestamp,
        UpdatedTableRow,
    },
    event::{BeginEvent, Event, UpdateEvent},
    schema::{IdentityType, ReplicatedTableSchema},
};
use walle_core::{Change, Op, Origin, Position, Row, SourceId, Txn, Value, schema::Column};

/// Microseconds between the Unix epoch and the Postgres epoch (2000-01-01).
const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;
/// `NaiveDate::num_days_from_ce` of 1970-01-01.
const UNIX_EPOCH_DAYS_FROM_CE: i32 = 719_163;
const MICROS_PER_SEC: i64 = 1_000_000;
const END_OF_DAY_MICROS: i64 = 86_400 * MICROS_PER_SEC;

/// Context supplied by the caller for every converted event.
#[derive(Debug, Clone)]
pub struct ChangeContext {
    pub source_id: SourceId,
    pub txn: Option<Txn>,
}

/// Shift a Postgres-epoch microsecond timestamp to the Unix epoch.
pub fn pg_micros_to_unix_micros(pg_micros: i64) -> i64 {
    pg_micros.saturating_add(PG_EPOCH_OFFSET_MICROS)
}

/// Build the transaction descriptor from a `Begin` event.
///
/// `seq` is the event's transaction ordinal. `last` is always false: etl may split a transaction
/// across batches, so real transaction boundaries are not known here.
pub fn txn_from_begin(begin: &BeginEvent) -> Txn {
    Txn {
        id: u64::from(begin.xid),
        commit_ts: pg_micros_to_unix_micros(begin.timestamp),
        seq: u32::try_from(begin.tx_ordinal).unwrap_or(u32::MAX),
        last: false,
    }
}

fn naive_time_micros(time: chrono::NaiveTime) -> i64 {
    i64::from(time.num_seconds_from_midnight()) * MICROS_PER_SEC
        + i64::from(time.nanosecond() / 1_000)
}

fn pg_time_micros(time: &PgTime) -> i64 {
    match time {
        PgTime::Value(t) => naive_time_micros(*t),
        PgTime::EndOfDay => END_OF_DAY_MICROS,
    }
}

fn date_value(date: &Date<chrono::NaiveDate>) -> Value {
    Value::Date(match date {
        Date::Value(d) => d.num_days_from_ce() - UNIX_EPOCH_DAYS_FROM_CE,
        Date::PosInfinity => i32::MAX,
        Date::NegInfinity => i32::MIN,
    })
}

fn timestamp_micros(ts: &Timestamp<chrono::NaiveDateTime>) -> i64 {
    match ts {
        Timestamp::Value(t) => t.and_utc().timestamp_micros(),
        Timestamp::PosInfinity => i64::MAX,
        Timestamp::NegInfinity => i64::MIN,
    }
}

fn timestamptz_micros(ts: &Timestamp<chrono::DateTime<chrono::Utc>>) -> i64 {
    match ts {
        Timestamp::Value(t) => t.timestamp_micros(),
        Timestamp::PosInfinity => i64::MAX,
        Timestamp::NegInfinity => i64::MIN,
    }
}

fn numeric_value(n: &PgNumeric) -> Value {
    Value::Decimal(match n {
        PgNumeric::NaN => "NaN".to_owned(),
        PgNumeric::PositiveInfinity => "Infinity".to_owned(),
        PgNumeric::NegativeInfinity => "-Infinity".to_owned(),
        finite @ PgNumeric::Value { .. } => finite.to_string(),
    })
}

fn timetz_value(t: &PgTimeTz) -> Value {
    // etl exposes a chrono `FixedOffset`, whose `local_minus_utc` is already seconds east of UTC
    // (`12:00:00-05` parses to -18000), which is the unit `Value::TimeTz` uses.
    Value::TimeTz {
        micros: pg_time_micros(&t.time()),
        offset_secs: t.offset().local_minus_utc(),
    }
}

fn array<T>(items: &[Option<T>], f: impl Fn(&T) -> Value) -> Value {
    Value::Array(
        items
            .iter()
            .map(|item| item.as_ref().map_or(Value::Null, &f))
            .collect(),
    )
}

fn array_value(cell: &ArrayCell) -> Value {
    match cell {
        ArrayCell::Bool(v) => array(v, |x| Value::Bool(*x)),
        ArrayCell::String(v) => array(v, |x| Value::Text(x.clone())),
        ArrayCell::I16(v) => array(v, |x| Value::Int(i64::from(*x))),
        ArrayCell::I32(v) => array(v, |x| Value::Int(i64::from(*x))),
        ArrayCell::U32(v) => array(v, |x| Value::Int(i64::from(*x))),
        ArrayCell::I64(v) => array(v, |x| Value::Int(*x)),
        ArrayCell::F32(v) => array(v, |x| Value::Float(f64::from(*x))),
        ArrayCell::F64(v) => array(v, |x| Value::Float(*x)),
        ArrayCell::Numeric(v) => array(v, numeric_value),
        ArrayCell::Date(v) => array(v, date_value),
        ArrayCell::Time(v) => array(v, |x| Value::Time(pg_time_micros(x))),
        ArrayCell::TimeTz(v) => array(v, timetz_value),
        ArrayCell::Timestamp(v) => array(v, |x| Value::Timestamp(timestamp_micros(x))),
        ArrayCell::TimestampTz(v) => array(v, |x| Value::TimestampTz(timestamptz_micros(x))),
        ArrayCell::Uuid(v) => array(v, |x| Value::Uuid(*x.as_bytes())),
        ArrayCell::Json(v) => array(v, |x| Value::Json(x.clone())),
        ArrayCell::Bytes(v) => array(v, |x| Value::Bytes(Bytes::copy_from_slice(x))),
    }
}

/// Convert one etl cell into a walle value.
pub fn cell_to_value(cell: &Cell) -> Value {
    match cell {
        Cell::Null => Value::Null,
        Cell::Bool(b) => Value::Bool(*b),
        Cell::String(s) => Value::Text(s.clone()),
        Cell::I16(i) => Value::Int(i64::from(*i)),
        Cell::I32(i) => Value::Int(i64::from(*i)),
        Cell::U32(i) => Value::Int(i64::from(*i)),
        Cell::I64(i) => Value::Int(*i),
        Cell::F32(f) => Value::Float(f64::from(*f)),
        Cell::F64(f) => Value::Float(*f),
        Cell::Numeric(n) => numeric_value(n),
        Cell::Date(d) => date_value(d),
        Cell::Time(t) => Value::Time(pg_time_micros(t)),
        Cell::TimeTz(t) => timetz_value(t),
        Cell::Timestamp(t) => Value::Timestamp(timestamp_micros(t)),
        Cell::TimestampTz(t) => Value::TimestampTz(timestamptz_micros(t)),
        Cell::Uuid(u) => Value::Uuid(*u.as_bytes()),
        Cell::Json(j) => Value::Json(j.clone()),
        Cell::Bytes(b) => Value::Bytes(Bytes::copy_from_slice(b)),
        Cell::Array(a) => array_value(a),
    }
}

fn to_row(row: &TableRow) -> Row {
    Row(row.values().iter().map(cell_to_value).collect())
}

/// Positions of the primary-key columns (in key order) within `columns`.
fn pk_positions<'a>(columns: impl Iterator<Item = &'a etl::schema::ColumnSchema>) -> Vec<usize> {
    let mut found: Vec<(i32, usize)> = columns
        .enumerate()
        .filter_map(|(idx, c)| c.primary_key_ordinal_position.map(|ord| (ord, idx)))
        .collect();
    found.sort_unstable();
    found.into_iter().map(|(_, idx)| idx).collect()
}

/// The canonical key columns of a table, decided from its schema alone so that insert, update and
/// delete of one row always produce the same key (and so the same group key).
///
/// - Primary key present, fully replicated and carried by every row image (identity is FULL, or
///   contains every PK column): the primary-key columns in key order.
/// - Otherwise the replica-identity columns, in identity order.
/// - No usable identity: empty (the table is a single ordering group).
struct KeyPlan {
    /// Key positions within a full replicated-width row image.
    full: Vec<usize>,
    /// Key positions within a replica-identity (dense, identity-only) row image.
    identity: Vec<usize>,
}

impl KeyPlan {
    fn of(schema: &ReplicatedTableSchema) -> Self {
        let identity_names: Vec<&str> = schema
            .identity_column_schemas()
            .map(|c| c.name.as_str())
            .collect();
        let pk_names: Vec<&str> = schema
            .primary_key_column_schemas()
            .map(|c| c.name.as_str())
            .collect();
        let use_pk = !pk_names.is_empty()
            && schema.all_primary_key_columns_replicated()
            && (schema.identity_type() == IdentityType::Full
                || pk_names.iter().all(|n| identity_names.contains(n)));
        if use_pk {
            Self {
                full: pk_positions(schema.column_schemas()),
                identity: pk_positions(schema.identity_column_schemas()),
            }
        } else {
            Self {
                full: schema
                    .column_schemas()
                    .enumerate()
                    .filter(|(_, c)| identity_names.contains(&c.name.as_str()))
                    .map(|(idx, _)| idx)
                    .collect(),
                identity: (0..identity_names.len()).collect(),
            }
        }
    }
}

/// The key of a full replicated-width row of `schema`, by the same rule as a streamed change's
/// `key` (so a chunk row and a streamed change of one row share a group key).
pub(crate) fn key_for(schema: &ReplicatedTableSchema, full_row: &[Cell]) -> Row {
    pick(full_row, &KeyPlan::of(schema).full)
}

/// For an update whose old row image shows another key than `new_key` (the converted change's
/// key), the old key, by the same rule. `None` for every other event, and when the old image is
/// absent or carries the same key.
#[cfg(test)]
fn moved_key(event: &Event, new_key: &Row) -> Option<Row> {
    let Event::Update(e) = event else {
        return None;
    };
    old_key_if_moved(e, &KeyPlan::of(&e.replicated_table_schema), new_key)
}

/// The old key of update `e` under `plan` if it differs from `new_key`. pgoutput sends the old key image (`K`) only when the key changed, and the
/// full old row (`O`) on every update under `REPLICA IDENTITY FULL`; comparing against a full new
/// row allocates nothing unless the key changed.
fn old_key_if_moved(e: &UpdateEvent, plan: &KeyPlan, new_key: &Row) -> Option<Row> {
    let old = e.old_table_row.as_ref()?;
    let (old_cells, old_positions) = match old {
        OldTableRow::Full(row) => (row.values(), &plan.full),
        OldTableRow::Key(row) => (row.values(), &plan.identity),
    };
    if let UpdatedTableRow::Full(new) = &e.updated_table_row
        && old_positions.len() == plan.full.len()
        && old_positions
            .iter()
            .zip(&plan.full)
            .all(|(&o, &n)| old_cells.get(o) == new.values().get(n))
    {
        return None;
    }
    let old_key = pick(old_cells, old_positions);
    (old_key != *new_key).then_some(old_key)
}

/// The group key `change` would have with `key` instead of its own; `change` is left unchanged.
pub(crate) fn group_key_with(change: &mut Change, key: Row) -> Bytes {
    let own = std::mem::replace(&mut change.key, key);
    let group_key = change.group_key();
    change.key = own;
    group_key
}

fn pick(values: &[Cell], positions: &[usize]) -> Row {
    Row(positions
        .iter()
        .filter_map(|&i| values.get(i))
        .map(cell_to_value)
        .collect())
}

/// Expand an etl partial row image to full width, with missing columns as `Null`.
fn expand_partial(total: usize, present: &[Cell], missing: &[usize]) -> Vec<Value> {
    let mut present = present.iter();
    (0..total)
        .map(|idx| {
            if missing.contains(&idx) {
                Value::Null
            } else {
                present.next().map_or(Value::Null, cell_to_value)
            }
        })
        .collect()
}

fn base_change(
    op: Op,
    schema: &ReplicatedTableSchema,
    lsn: u64,
    tx_ordinal: u64,
    ctx: &ChangeContext,
) -> Change {
    let name = schema.name();
    Change {
        replay: None,
        output_index: 0,
        enriched: None,
        source_id: ctx.source_id.clone(),
        namespace: name.schema.clone(),
        table: name.name.clone(),
        op,
        key: Row(Vec::new()),
        before: None,
        after: None,
        changed_cols: None,
        schema_version: 0,
        position: Position::postgres(lsn, tx_ordinal),
        txn: ctx.txn.clone().map(|t| Txn {
            seq: u32::try_from(tx_ordinal).unwrap_or(u32::MAX),
            ..t
        }),
        origin: Origin::Stream,
        message: None,
        schema: None,
        trace: None,
        route: None,
    }
}

/// Convert an etl event into walle changes, each paired with the schema it was decoded with.
///
/// Insert, update and delete yield one change. A `Truncate` yields one change per truncated table,
/// in order; all share the event's position, so their idempotency keys (source + position) are
/// equal while their group keys differ. `Begin`, `Commit` and `Relation` yield nothing.
pub fn event_to_changes<'a>(
    event: &'a Event,
    ctx: &ChangeContext,
) -> Vec<(Change, &'a ReplicatedTableSchema)> {
    match event {
        Event::Truncate(e) => e
            .truncated_tables
            .iter()
            .map(|schema| {
                let change =
                    base_change(Op::Truncate, schema, e.commit_lsn.into(), e.tx_ordinal, ctx);
                (change, schema)
            })
            .collect(),
        other => row_event_to_change(other, ctx)
            .map(|(change, schema, _)| (change, schema))
            .into_iter()
            .collect(),
    }
}

/// Like [`event_to_changes`], appending to `out`; also returns, for an update that moved its row
/// to another key, the old key (by the same rule as `change.key`).
pub(crate) fn convert_event<'a>(
    event: &'a Event,
    ctx: &ChangeContext,
    out: &mut Vec<(Change, &'a ReplicatedTableSchema)>,
) -> Option<Row> {
    if let Event::Truncate(_) = event {
        out.extend(event_to_changes(event, ctx));
        return None;
    }
    let (change, schema, moved) = row_event_to_change(event, ctx)?;
    out.push((change, schema));
    moved
}

/// The replicated columns of `schema` (those selected by the `RELATION` mask), in row order, as
/// registered in the schema history. `key_ordinal` follows the canonical key rule of `change.key`.
pub fn schema_columns(schema: &ReplicatedTableSchema) -> Vec<Column> {
    let key_positions = KeyPlan::of(schema).full;
    schema
        .column_schemas()
        .enumerate()
        .map(|(idx, c)| Column {
            name: c.name.clone(),
            type_name: c.typ.name().to_owned(),
            nullable: c.nullable,
            key_ordinal: key_positions
                .iter()
                .position(|&p| p == idx)
                .and_then(|i| u16::try_from(i + 1).ok()),
            source: serde_json::json!({
                "attnum": c.ordinal_position,
                "type_oid": c.typ.oid(),
                "typmod": c.modifier,
            }),
        })
        .collect()
}

/// One row event as a change, with the old key if it is an update that moved its row.
fn row_event_to_change<'a>(
    event: &'a Event,
    ctx: &ChangeContext,
) -> Option<(Change, &'a ReplicatedTableSchema, Option<Row>)> {
    match event {
        Event::Begin(_) | Event::Commit(_) | Event::Relation(_) | Event::Truncate(_) => None,
        Event::Insert(e) => {
            let schema = &e.replicated_table_schema;
            let mut c = base_change(Op::Insert, schema, e.commit_lsn.into(), e.tx_ordinal, ctx);
            c.key = pick(e.table_row.values(), &KeyPlan::of(schema).full);
            c.after = Some(to_row(&e.table_row));
            Some((c, schema, None))
        }
        Event::Update(e) => {
            let schema = &e.replicated_table_schema;
            let mut c = base_change(Op::Update, schema, e.commit_lsn.into(), e.tx_ordinal, ctx);
            let plan = KeyPlan::of(schema);
            match &e.updated_table_row {
                UpdatedTableRow::Full(row) => {
                    c.key = pick(row.values(), &plan.full);
                    c.after = Some(to_row(row));
                }
                UpdatedTableRow::Partial(partial) => {
                    let missing = partial.missing_column_indexes();
                    let after = expand_partial(partial.total_columns(), partial.values(), missing);
                    let positions = &plan.full;
                    c.key = Row(positions
                        .iter()
                        .filter_map(|&i| after.get(i))
                        .cloned()
                        .collect());
                    c.changed_cols = Some(
                        (0..partial.total_columns())
                            .filter(|i| !missing.contains(i))
                            .filter_map(|i| u16::try_from(i).ok())
                            .collect(),
                    );
                    c.after = Some(Row(after));
                }
            }
            if let Some(OldTableRow::Full(old)) = &e.old_table_row {
                c.before = Some(to_row(old));
            }
            let moved = old_key_if_moved(e, &plan, &c.key);
            Some((c, schema, moved))
        }
        Event::Delete(e) => {
            let schema = &e.replicated_table_schema;
            let mut c = base_change(Op::Delete, schema, e.commit_lsn.into(), e.tx_ordinal, ctx);
            match &e.old_table_row {
                Some(OldTableRow::Full(old)) => {
                    c.key = pick(old.values(), &KeyPlan::of(schema).full);
                    c.before = Some(to_row(old));
                }
                Some(OldTableRow::Key(old)) => {
                    c.key = pick(old.values(), &KeyPlan::of(schema).identity);
                }
                None => {}
            }
            Some((c, schema, None))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::{FixedOffset, NaiveDate, NaiveTime, TimeZone, Utc};
    use etl::{
        data::{
            ArrayCell, Date, OldTableRow, PartialTableRow, PgNumeric, PgTime, PgTimeTz, TableRow,
            Timestamp, UpdatedTableRow,
        },
        event::{CommitEvent, DeleteEvent, InsertEvent, TruncateEvent, UpdateEvent},
        schema::{
            ColumnSchema, IdentityMask, PgLsn, ReplicatedTableSchema, ReplicationMask, TableId,
            TableName, TableSchema, Type,
        },
    };
    use walle_core::{Op, Origin, Row};

    use super::*;

    fn schema() -> ReplicatedTableSchema {
        let table = TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "users".to_owned()),
            vec![
                ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
                ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
                ColumnSchema::new("bio".to_owned(), Type::TEXT, -1, 3, true),
            ],
        );
        ReplicatedTableSchema::all(Arc::new(table))
    }

    fn one(event: &Event) -> Change {
        let mut changes = event_to_changes(event, &ctx());
        assert_eq!(changes.len(), 1);
        changes.remove(0).0
    }

    fn ctx() -> ChangeContext {
        ChangeContext {
            source_id: SourceId::from("pg"),
            txn: None,
        }
    }

    fn row(cells: Vec<Cell>) -> TableRow {
        TableRow::new(cells)
    }

    #[test]
    fn ints_map_to_int() {
        assert_eq!(cell_to_value(&Cell::I16(-3)), Value::Int(-3));
        assert_eq!(cell_to_value(&Cell::I32(7)), Value::Int(7));
        assert_eq!(
            cell_to_value(&Cell::U32(u32::MAX)),
            Value::Int(i64::from(u32::MAX))
        );
        assert_eq!(cell_to_value(&Cell::I64(i64::MIN)), Value::Int(i64::MIN));
        assert_eq!(cell_to_value(&Cell::F32(1.5)), Value::Float(1.5));
        assert_eq!(cell_to_value(&Cell::F64(2.5)), Value::Float(2.5));
    }

    #[test]
    fn numeric_nan_and_infinity_map_to_decimal_strings() {
        assert_eq!(
            cell_to_value(&Cell::Numeric(PgNumeric::NaN)),
            Value::Decimal("NaN".into())
        );
        assert_eq!(
            cell_to_value(&Cell::Numeric(PgNumeric::PositiveInfinity)),
            Value::Decimal("Infinity".into())
        );
        assert_eq!(
            cell_to_value(&Cell::Numeric(PgNumeric::NegativeInfinity)),
            Value::Decimal("-Infinity".into())
        );
        let finite: PgNumeric = "-12.340".parse().unwrap();
        assert_eq!(
            cell_to_value(&Cell::Numeric(finite)),
            Value::Decimal("-12.340".into())
        );
    }

    #[test]
    fn timestamp_infinity_maps_to_sentinel() {
        assert_eq!(
            cell_to_value(&Cell::Timestamp(Timestamp::PosInfinity)),
            Value::Timestamp(i64::MAX)
        );
        assert_eq!(
            cell_to_value(&Cell::Timestamp(Timestamp::NegInfinity)),
            Value::Timestamp(i64::MIN)
        );
        assert_eq!(
            cell_to_value(&Cell::TimestampTz(Timestamp::PosInfinity)),
            Value::TimestampTz(i64::MAX)
        );
        assert_eq!(
            cell_to_value(&Cell::TimestampTz(Timestamp::NegInfinity)),
            Value::TimestampTz(i64::MIN)
        );
        assert_eq!(
            cell_to_value(&Cell::Date(Date::PosInfinity)),
            Value::Date(i32::MAX)
        );
        assert_eq!(
            cell_to_value(&Cell::Date(Date::NegInfinity)),
            Value::Date(i32::MIN)
        );
    }

    #[test]
    fn timestamptz_maps_to_unix_micros() {
        let ts = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap();
        assert_eq!(
            cell_to_value(&Cell::TimestampTz(Timestamp::Value(ts))),
            Value::TimestampTz(1_704_067_200_000_000)
        );
        let naive = NaiveDate::from_ymd_opt(1970, 1, 1)
            .unwrap()
            .and_hms_micro_opt(0, 0, 1, 5)
            .unwrap();
        assert_eq!(
            cell_to_value(&Cell::Timestamp(Timestamp::Value(naive))),
            Value::Timestamp(1_000_005)
        );
    }

    #[test]
    fn dates_and_times_map_to_epoch_units() {
        let d = NaiveDate::from_ymd_opt(1970, 1, 2).unwrap();
        assert_eq!(cell_to_value(&Cell::Date(Date::Value(d))), Value::Date(1));
        let d = NaiveDate::from_ymd_opt(1969, 12, 31).unwrap();
        assert_eq!(cell_to_value(&Cell::Date(Date::Value(d))), Value::Date(-1));
        let t = NaiveTime::from_hms_micro_opt(1, 2, 3, 4).unwrap();
        assert_eq!(
            cell_to_value(&Cell::Time(PgTime::Value(t))),
            Value::Time(((3600 + 120 + 3) * 1_000_000) + 4)
        );
        assert_eq!(
            cell_to_value(&Cell::Time(PgTime::EndOfDay)),
            Value::Time(86_400_000_000)
        );
    }

    #[test]
    fn timetz_offset_is_seconds_east_of_utc() {
        // Postgres renders `12:00:00-05` for a zone five hours west of UTC.
        let parsed: PgTimeTz = "12:00:00-05".parse().unwrap();
        assert_eq!(
            cell_to_value(&Cell::TimeTz(parsed)),
            Value::TimeTz {
                micros: 12 * 3600 * 1_000_000,
                offset_secs: -18_000
            }
        );
        let east = PgTimeTz::new(
            NaiveTime::from_hms_opt(0, 30, 0).unwrap(),
            FixedOffset::east_opt(5 * 3600 + 1800).unwrap(),
        );
        assert_eq!(
            cell_to_value(&Cell::TimeTz(east)),
            Value::TimeTz {
                micros: 1_800_000_000,
                offset_secs: 19_800
            }
        );
    }

    #[test]
    fn scalars_map_to_their_values() {
        assert_eq!(cell_to_value(&Cell::Null), Value::Null);
        assert_eq!(cell_to_value(&Cell::Bool(true)), Value::Bool(true));
        assert_eq!(
            cell_to_value(&Cell::String("x".into())),
            Value::Text("x".into())
        );
        assert_eq!(
            cell_to_value(&Cell::Bytes(vec![1, 2])),
            Value::Bytes(bytes::Bytes::from_static(&[1, 2]))
        );
        assert_eq!(
            cell_to_value(&Cell::Json(serde_json_value())),
            Value::Json(serde_json_value())
        );
        let u = uuid::Uuid::from_u128(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10);
        assert_eq!(cell_to_value(&Cell::Uuid(u)), Value::Uuid(*u.as_bytes()));
    }

    fn serde_json_value() -> serde_json::Value {
        serde_json::json!({"a": [1, null]})
    }

    #[test]
    fn array_with_nulls() {
        let cell = Cell::Array(ArrayCell::I32(vec![Some(1), None, Some(3)]));
        assert_eq!(
            cell_to_value(&cell),
            Value::Array(vec![Value::Int(1), Value::Null, Value::Int(3)])
        );
        let cell = Cell::Array(ArrayCell::String(vec![None, Some("a".into())]));
        assert_eq!(
            cell_to_value(&cell),
            Value::Array(vec![Value::Null, Value::Text("a".into())])
        );
    }

    #[test]
    fn begin_timestamp_epoch_shift() {
        assert_eq!(pg_micros_to_unix_micros(0), 946_684_800_000_000);
        let begin = BeginEvent {
            commit_lsn: PgLsn::from(10),
            tx_ordinal: 4,
            timestamp: 0,
            xid: 77,
        };
        assert_eq!(
            txn_from_begin(&begin),
            Txn {
                id: 77,
                commit_ts: 946_684_800_000_000,
                seq: 4,
                last: false
            }
        );
    }

    #[test]
    fn insert_event_to_change() {
        let event = Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(0x16_B374_D848),
            tx_ordinal: 9,
            replicated_table_schema: schema(),
            table_row: row(vec![Cell::I64(42), Cell::String("ann".into()), Cell::Null]),
        });
        let txn = Txn {
            id: 5,
            commit_ts: 1,
            seq: 9,
            last: false,
        };
        let mut cs = event_to_changes(
            &event,
            &ChangeContext {
                txn: Some(txn.clone()),
                ..ctx()
            },
        );
        assert_eq!(cs.len(), 1);
        let c = cs.remove(0).0;
        assert_eq!(c.op, Op::Insert);
        assert_eq!(c.namespace, "public");
        assert_eq!(c.table, "users");
        assert_eq!(c.key, Row(vec![Value::Int(42)]));
        assert_eq!(
            c.after,
            Some(Row(vec![
                Value::Int(42),
                Value::Text("ann".into()),
                Value::Null
            ]))
        );
        assert_eq!(c.before, None);
        assert_eq!(c.changed_cols, None);
        assert_eq!(c.position.as_postgres(), Some((0x16_B374_D848, 9)));
        assert_eq!(c.txn, Some(txn));
        assert_eq!(c.origin, Origin::Stream);
        assert_eq!(c.schema_version, 0);
        assert_eq!(c.source_id, SourceId::from("pg"));
    }

    #[test]
    fn update_with_full_old_row_sets_before() {
        let event = Event::Update(UpdateEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 2,
            replicated_table_schema: schema(),
            updated_table_row: UpdatedTableRow::Full(row(vec![
                Cell::I64(1),
                Cell::String("new".into()),
                Cell::Null,
            ])),
            old_table_row: Some(OldTableRow::Full(row(vec![
                Cell::I64(1),
                Cell::String("old".into()),
                Cell::Null,
            ]))),
        });
        let c = one(&event);
        assert_eq!(c.op, Op::Update);
        assert_eq!(c.key, Row(vec![Value::Int(1)]));
        assert_eq!(c.before.unwrap().0[1], Value::Text("old".into()));
        assert_eq!(c.after.unwrap().0[1], Value::Text("new".into()));
        assert_eq!(c.changed_cols, None);
    }

    #[test]
    fn update_with_key_old_row_has_no_before() {
        let event = Event::Update(UpdateEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 2,
            replicated_table_schema: schema(),
            updated_table_row: UpdatedTableRow::Full(row(vec![
                Cell::I64(1),
                Cell::Null,
                Cell::Null,
            ])),
            old_table_row: Some(OldTableRow::Key(row(vec![Cell::I64(1)]))),
        });
        let c = one(&event);
        assert_eq!(c.before, None);
    }

    #[test]
    fn partial_update_fills_missing_columns_with_null() {
        // Column 2 (`bio`) was an unchanged TOAST value and is absent from the row image.
        let partial = PartialTableRow::new(
            3,
            row(vec![Cell::I64(1), Cell::String("new".into())]),
            vec![2],
        );
        let event = Event::Update(UpdateEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 2,
            replicated_table_schema: schema(),
            updated_table_row: UpdatedTableRow::Partial(partial),
            old_table_row: None,
        });
        let c = one(&event);
        assert_eq!(
            c.after,
            Some(Row(vec![
                Value::Int(1),
                Value::Text("new".into()),
                Value::Null
            ]))
        );
        assert_eq!(c.changed_cols, Some(vec![0, 1]));
        assert_eq!(c.key, Row(vec![Value::Int(1)]));
    }

    #[test]
    fn delete_with_key_only_old_row() {
        let event = Event::Delete(DeleteEvent {
            commit_lsn: PgLsn::from(3),
            tx_ordinal: 1,
            replicated_table_schema: schema(),
            old_table_row: Some(OldTableRow::Key(row(vec![Cell::I64(8)]))),
        });
        let c = one(&event);
        assert_eq!(c.op, Op::Delete);
        assert_eq!(c.key, Row(vec![Value::Int(8)]));
        assert_eq!(c.before, None);
        assert_eq!(c.after, None);
    }

    #[test]
    fn delete_with_full_old_row_sets_before_and_key() {
        let old = row(vec![Cell::I64(8), Cell::String("z".into()), Cell::Null]);
        let event = Event::Delete(DeleteEvent {
            commit_lsn: PgLsn::from(3),
            tx_ordinal: 1,
            replicated_table_schema: schema(),
            old_table_row: Some(OldTableRow::Full(old)),
        });
        let c = one(&event);
        assert_eq!(c.key, Row(vec![Value::Int(8)]));
        assert_eq!(c.before.unwrap().0.len(), 3);
    }

    #[test]
    fn truncate_event_names_the_table() {
        let event = Event::Truncate(TruncateEvent {
            commit_lsn: PgLsn::from(4),
            tx_ordinal: 0,
            options: 0,
            truncated_tables: vec![schema()],
        });
        let c = one(&event);
        assert_eq!(c.op, Op::Truncate);
        assert_eq!(
            (c.namespace.as_str(), c.table.as_str()),
            ("public", "users")
        );
        assert_eq!(c.key, Row(vec![]));
        assert_eq!(c.after, None);
    }

    #[test]
    fn begin_and_commit_are_skipped() {
        let begin = BeginEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 0,
            timestamp: 0,
            xid: 1,
        };
        let commit = CommitEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 1,
            flags: 0,
            end_lsn: PgLsn::from(2),
            timestamp: 0,
        };
        assert!(event_to_changes(&Event::Begin(begin), &ctx()).is_empty());
        assert!(event_to_changes(&Event::Commit(commit), &ctx()).is_empty());
    }

    #[test]
    fn multi_table_truncate_yields_one_change_per_table() {
        let other = {
            let table = TableSchema::new(
                TableId::new(2),
                TableName::new("app".to_owned(), "orders".to_owned()),
                vec![
                    ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false)
                        .with_primary_key(1),
                ],
            );
            ReplicatedTableSchema::all(Arc::new(table))
        };
        let event = Event::Truncate(TruncateEvent {
            commit_lsn: PgLsn::from(4),
            tx_ordinal: 3,
            options: 0,
            truncated_tables: vec![schema(), other],
        });
        let pairs = event_to_changes(&event, &ctx());
        // Each change is paired with its own table's schema.
        let schema_names: Vec<_> = pairs
            .iter()
            .map(|(_, s)| (s.name().schema.as_str(), s.name().name.as_str()))
            .collect();
        assert_eq!(schema_names, [("public", "users"), ("app", "orders")]);
        let changes: Vec<Change> = pairs.into_iter().map(|(c, _)| c).collect();
        let names: Vec<_> = changes
            .iter()
            .map(|c| (c.namespace.as_str(), c.table.as_str()))
            .collect();
        assert_eq!(names, [("public", "users"), ("app", "orders")]);
        assert!(changes.iter().all(|c| c.op == Op::Truncate));
        assert!(
            changes
                .iter()
                .all(|c| c.position.as_postgres() == Some((4, 3)))
        );
        assert_ne!(changes[0].group_key(), changes[1].group_key());
        assert_ne!(changes[0].idempotency_key(), changes[1].idempotency_key());
    }

    /// Table `(id pk, email, name)` with the given identity columns (by name).
    fn identity_schema(pk: bool, identity: &[&str]) -> ReplicatedTableSchema {
        let mut id = ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false);
        if pk {
            id = id.with_primary_key(1);
        }
        let table = Arc::new(TableSchema::new(
            TableId::new(7),
            TableName::new("public".to_owned(), "accounts".to_owned()),
            vec![
                id,
                ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 2, false),
                ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 3, true),
            ],
        ));
        let names = identity.iter().map(|n| (*n).to_owned()).collect();
        let identity_mask = IdentityMask::try_build(&table, &names).unwrap();
        let mask = ReplicationMask::all(&table);
        ReplicatedTableSchema::from_masks(table, mask, identity_mask)
    }

    fn full_row() -> TableRow {
        row(vec![
            Cell::I64(1),
            Cell::String("a@x".into()),
            Cell::String("n".into()),
        ])
    }

    /// Insert, update and delete of the same row; `old_key` is the delete's old key image.
    fn three_ops(schema: &ReplicatedTableSchema, old: OldTableRow) -> [Change; 3] {
        let insert = one(&Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 1,
            replicated_table_schema: schema.clone(),
            table_row: full_row(),
        }));
        let update = one(&Event::Update(UpdateEvent {
            commit_lsn: PgLsn::from(2),
            tx_ordinal: 1,
            replicated_table_schema: schema.clone(),
            updated_table_row: UpdatedTableRow::Full(full_row()),
            old_table_row: None,
        }));
        let delete = one(&Event::Delete(DeleteEvent {
            commit_lsn: PgLsn::from(3),
            tx_ordinal: 1,
            replicated_table_schema: schema.clone(),
            old_table_row: Some(old),
        }));
        [insert, update, delete]
    }

    fn assert_same_key(changes: &[Change; 3], expected: Row) {
        for c in changes {
            assert_eq!(c.key, expected);
            assert_eq!(c.group_key(), changes[0].group_key());
        }
    }

    #[test]
    fn delete_key_matches_insert_key_with_default_identity() {
        let schema = identity_schema(true, &["id"]);
        let ops = three_ops(&schema, OldTableRow::Key(row(vec![Cell::I64(1)])));
        assert_same_key(&ops, Row(vec![Value::Int(1)]));
    }

    #[test]
    fn using_index_identity_without_pk_uses_identity_columns_for_all_ops() {
        let schema = identity_schema(true, &["email"]);
        let ops = three_ops(
            &schema,
            OldTableRow::Key(row(vec![Cell::String("a@x".into())])),
        );
        assert_same_key(&ops, Row(vec![Value::Text("a@x".into())]));
    }

    #[test]
    fn identity_index_without_pk_table_uses_identity_columns() {
        let schema = identity_schema(false, &["email"]);
        let ops = three_ops(
            &schema,
            OldTableRow::Key(row(vec![Cell::String("a@x".into())])),
        );
        assert_same_key(&ops, Row(vec![Value::Text("a@x".into())]));
    }

    #[test]
    fn full_identity_uses_pk() {
        let schema = identity_schema(true, &["id", "email", "name"]);
        let ops = three_ops(&schema, OldTableRow::Full(full_row()));
        assert_same_key(&ops, Row(vec![Value::Int(1)]));
    }

    #[test]
    fn no_pk_no_identity_gives_empty_key() {
        let schema = identity_schema(false, &[]);
        let ops = three_ops(&schema, OldTableRow::Key(row(vec![])));
        assert_same_key(&ops, Row(vec![]));
    }

    #[test]
    fn txn_seq_is_per_event_ordinal() {
        let txn = Txn {
            id: 5,
            commit_ts: 77,
            seq: 0,
            last: false,
        };
        let ctx = ChangeContext {
            txn: Some(txn),
            ..ctx()
        };
        let mk = |ordinal| {
            Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(9),
                tx_ordinal: ordinal,
                replicated_table_schema: schema(),
                table_row: row(vec![Cell::I64(1), Cell::Null, Cell::Null]),
            })
        };
        let a = event_to_changes(&mk(1), &ctx).remove(0).0.txn.unwrap();
        let b = event_to_changes(&mk(2), &ctx).remove(0).0.txn.unwrap();
        assert_eq!((a.seq, b.seq), (1, 2));
        assert_eq!((a.id, a.commit_ts, b.id, b.commit_ts), (5, 77, 5, 77));
    }

    #[test]
    fn schema_columns_follow_relation_mask() {
        let table = TableSchema::new(
            TableId::new(7),
            TableName::new("public".to_owned(), "t".to_owned()),
            vec![
                ColumnSchema::new("b".to_owned(), Type::TEXT, -1, 2, true),
                ColumnSchema::new("a".to_owned(), Type::INT4, -1, 1, false).with_primary_key(2),
                ColumnSchema::new("gone".to_owned(), Type::TEXT, -1, 3, true),
                ColumnSchema::new("c".to_owned(), Type::INT4_ARRAY, -1, 5, true)
                    .with_primary_key(1),
            ],
        );
        let masked = ReplicatedTableSchema::from_mask(
            Arc::new(table),
            ReplicationMask::from_bytes(vec![1, 1, 0, 1]),
        );
        let columns = schema_columns(&masked);
        let summary: Vec<_> = columns
            .iter()
            .map(|c| {
                (
                    c.name.as_str(),
                    c.type_name.as_str(),
                    c.nullable,
                    c.key_ordinal,
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                ("b", "text", true, None),
                ("a", "int4", false, Some(2)),
                ("c", "_int4", true, Some(1)),
            ]
        );
        assert_eq!(
            columns[1].source,
            serde_json::json!({"attnum": 1, "type_oid": Type::INT4.oid(), "typmod": -1})
        );
        assert_eq!(columns[2].source["attnum"], 5);
        // Same rule as `change.key`: the key is `c` then `a`.
        let event = Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 1,
            replicated_table_schema: masked.clone(),
            table_row: row(vec![Cell::String("x".into()), Cell::I32(10), Cell::Null]),
        });
        assert_eq!(one(&event).key, Row(vec![Value::Null, Value::Int(10)]));
        let pairs = event_to_changes(&event, &ctx());
        assert_eq!(schema_columns(pairs[0].1), columns);
    }

    /// `key_for` over a full row gives the key a streamed change of that row carries, for every
    /// key rule.
    #[test]
    fn key_for_matches_the_streamed_key() {
        for schema in [
            identity_schema(true, &["id"]),
            identity_schema(true, &["email"]),
            identity_schema(false, &["email"]),
            identity_schema(true, &["id", "email", "name"]),
            identity_schema(false, &[]),
        ] {
            let insert = one(&Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(1),
                tx_ordinal: 1,
                replicated_table_schema: schema.clone(),
                table_row: full_row(),
            }));
            assert_eq!(key_for(&schema, full_row().values()), insert.key);
        }
    }

    fn update(schema: &ReplicatedTableSchema, new: TableRow, old: Option<OldTableRow>) -> Event {
        Event::Update(UpdateEvent {
            commit_lsn: PgLsn::from(2),
            tx_ordinal: 1,
            replicated_table_schema: schema.clone(),
            updated_table_row: UpdatedTableRow::Full(new),
            old_table_row: old,
        })
    }

    fn moved(event: &Event) -> Option<Row> {
        moved_key(event, &one(event).key)
    }

    #[test]
    fn update_with_changed_key_yields_the_old_key() {
        let pk = identity_schema(true, &["id"]);
        let new = || {
            row(vec![
                Cell::I64(2),
                Cell::String("a@x".into()),
                Cell::String("n".into()),
            ])
        };
        // Default identity: pgoutput sends the old key image only when the key changed.
        let key_image = update(&pk, new(), Some(OldTableRow::Key(row(vec![Cell::I64(1)]))));
        assert_eq!(moved(&key_image), Some(Row(vec![Value::Int(1)])));
        // FULL identity: the old image is always sent.
        let full = identity_schema(true, &["id", "email", "name"]);
        let changed = update(&full, new(), Some(OldTableRow::Full(full_row())));
        assert_eq!(moved(&changed), Some(Row(vec![Value::Int(1)])));
        // Identity columns as the key (no usable primary key).
        let by_email = identity_schema(false, &["email"]);
        let renamed = row(vec![
            Cell::I64(1),
            Cell::String("b@x".into()),
            Cell::String("n".into()),
        ]);
        let event = update(
            &by_email,
            renamed,
            Some(OldTableRow::Key(row(vec![Cell::String("a@x".into())]))),
        );
        assert_eq!(moved(&event), Some(Row(vec![Value::Text("a@x".into())])));
    }

    #[test]
    fn update_with_same_key_or_no_old_image_yields_none() {
        let full = identity_schema(true, &["id", "email", "name"]);
        let renamed = row(vec![
            Cell::I64(1),
            Cell::String("a@x".into()),
            Cell::String("m".into()),
        ]);
        assert_eq!(
            moved(&update(&full, renamed, Some(OldTableRow::Full(full_row())))),
            None
        );
        let pk = identity_schema(true, &["id"]);
        assert_eq!(moved(&update(&pk, full_row(), None)), None);
        assert_eq!(
            moved(&update(
                &pk,
                full_row(),
                Some(OldTableRow::Key(row(vec![Cell::I64(1)])))
            )),
            None
        );
        let insert = Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 1,
            replicated_table_schema: pk,
            table_row: full_row(),
        });
        assert_eq!(moved(&insert), None);
    }

    /// The old key's group key is the one a change (a chunk row, say) of that key has.
    #[test]
    fn group_key_with_encodes_like_a_change_of_that_key() {
        let schema = identity_schema(true, &["id"]);
        let event = update(
            &schema,
            row(vec![Cell::I64(2), Cell::Null, Cell::Null]),
            Some(OldTableRow::Key(row(vec![Cell::I64(1)]))),
        );
        let mut change = one(&event);
        let new_group = change.group_key();
        let old = moved_key(&event, &change.key).unwrap();
        let old_group = group_key_with(&mut change, old);
        assert_eq!(change.group_key(), new_group, "the change keeps its key");
        let of_old_row = one(&Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 1,
            replicated_table_schema: schema,
            table_row: full_row(),
        }));
        assert_eq!(old_group, of_old_row.group_key());
    }
}
