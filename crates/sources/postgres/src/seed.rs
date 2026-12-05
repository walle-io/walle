//! Seed etl's state store so streaming starts without any objects in the source DB.
//!
//! etl's table-sync worker reads each table's schema through `etl.describe_table_schema` and
//! `etl.describe_table_identity`, functions its source migrations install in the source DB. walle
//! keeps the source free of such objects, so before the pipeline starts it reads the same
//! catalog data with plain read-only queries, builds the `TableSchema` etl would have built, and
//! stores it with the table marked `Ready`. etl then never runs table sync for these tables: the
//! apply worker decodes them from the stored schema plus the stream's `RELATION` messages.
//!
//! The schema is rewritten on every start, for every published table (`Ready` ones included),
//! as the union of the current catalog schema and every registered schema version the stream
//! can still replay from the apply slot's `confirmed_flush_lsn` (see [`crate::union`]). etl
//! decodes each `RELATION` message's columns by name from that one stored schema, so changes
//! from before a `DROP COLUMN` or `RENAME COLUMN` still decode with the columns they were
//! written with. Without etl's DDL event trigger nothing else advances the stored schema: after
//! DDL that adds a name (`ADD COLUMN`, `RENAME COLUMN`) etl rejects the next `RELATION` message,
//! the pipeline fails, and the source re-seeds and restarts it. The pipeline's store keeps the
//! seeded schemas in memory only (see [`crate::store`]).
//!
//! The queries mirror the etl source migrations at the pinned rev
//! (`crates/etl/migrations/source/20261109120000_describe_schema_fixed_rendering.up.sql` and
//! `20261018120000_identity_parent_fallback_partitions_only.up.sql`) and the bootstrap query in
//! `crates/etl/src/postgres/client/transaction.rs`; the mapping mirrors etl's
//! `build_table_schema` / `build_column_schemas` in `crates/etl/src/postgres/codec/event.rs`.

use std::collections::{BTreeSet, HashMap};

use etl::{
    schema::{ColumnSchema, SnapshotId, TableId, TableName, TableSchema},
    store::{SchemaStore, StateStore, TableState},
};
use etl_postgres::{
    default_expression::{DomainBaseType, replicated_column_default},
    publications::publication_table_ids_query,
    slots::EtlReplicationSlot,
    type_utils::convert_type_oid_to_type,
};
use sqlx::{Connection, PgConnection, Row};
use walle_core::{
    Position, SourceId,
    schema::{SchemaError, SchemaRegistry},
};

use crate::backfill::key::{CatalogIndex, read_catalog_indexes};
use crate::union::{UnionError, UnionSchema, replayable, union_schema};

/// One column as `etl.describe_table_schema` plus etl's base-type resolution report it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CatalogColumn {
    pub attname: String,
    pub attnum: i32,
    pub atttypid: u32,
    pub atttypmod: i32,
    pub formatted_type: String,
    pub base_type_oid: u32,
    pub base_typmod: i32,
    pub base_formatted_type: String,
    pub attnotnull: bool,
    pub default_expression: Option<String>,
}

/// One table as read from the source catalogs.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CatalogTable {
    pub oid: u32,
    pub schema_name: String,
    pub table_name: String,
    pub columns: Vec<CatalogColumn>,
    /// Primary-key `attnum`s in key order, falling back to the declarative-partition parent.
    pub primary_key_attnums: Vec<i32>,
    pub primary_key_deferrable: bool,
    /// `pg_class.relreplident`: `d` (default: the primary key), `n` (nothing), `f` (full) or `i`
    /// (an index).
    pub replica_identity: char,
}

/// Build the schema etl's bootstrap would store for `table`: columns in `attnum` order,
/// 1-based primary-key ordinals in key order, defaults filtered as etl filters them, and the
/// initial snapshot id.
pub(crate) fn table_schema(table: CatalogTable) -> TableSchema {
    let pk_positions: HashMap<i32, i32> = table
        .primary_key_attnums
        .iter()
        .zip(1..)
        .map(|(&attnum, position)| (attnum, position))
        .collect();
    let mut columns = table.columns;
    columns.sort_by_key(|c| c.attnum);
    let column_schemas = columns
        .into_iter()
        .map(|c| {
            let base_type = (c.base_type_oid != c.atttypid).then_some(DomainBaseType {
                oid: c.base_type_oid,
                modifier: c.base_typmod,
                formatted_type: &c.base_formatted_type,
            });
            let default_expression = c.default_expression.clone().and_then(|expression| {
                replicated_column_default(c.atttypid, &c.formatted_type, base_type, expression)
            });
            ColumnSchema::new(
                c.attname,
                convert_type_oid_to_type(c.atttypid),
                c.atttypmod,
                c.attnum,
                !c.attnotnull,
            )
            .with_primary_key_ordinal_position(pk_positions.get(&c.attnum).copied())
            .with_default_expression_option(default_expression)
        })
        .collect();
    TableSchema::with_snapshot_id(
        TableId::new(table.oid),
        TableName::new(table.schema_name, table.table_name),
        column_schemas,
        SnapshotId::initial(),
    )
    .with_primary_key_deferrable(table.primary_key_deferrable)
}

/// The session settings `etl.describe_table_schema` pins, so defaults render identically.
pub(crate) const PINNED_SETTINGS: &[&str] = &[
    "set local search_path = pg_catalog",
    "set local datestyle = 'ISO'",
    "set local intervalstyle = 'postgres'",
    "set local extra_float_digits = 3",
    "set local timezone = 'UTC'",
    "set local bytea_output = 'hex'",
    "set local standard_conforming_strings = on",
    "set local quote_all_identifiers = off",
];

const TABLE_NAME_SQL: &str = "
select n.nspname::text as schema_name, c.relname::text as table_name,
    c.relreplident::text as relreplident
from pg_catalog.pg_class c
join pg_catalog.pg_namespace n on n.oid = c.relnamespace
where c.oid = $1::int8::oid";

const COLUMNS_SQL: &str = "
select
    a.attname::text as attname,
    a.attnum::int4 as attnum,
    a.atttypid::int8 as atttypid,
    a.atttypmod::int4 as atttypmod,
    pg_catalog.format_type(a.atttypid, a.atttypmod)::text as formatted_type,
    b.base_type_oid::int8 as base_type_oid,
    b.base_typmod::int4 as base_typmod,
    pg_catalog.format_type(b.base_type_oid, b.base_typmod)::text as base_formatted_type,
    a.attnotnull as attnotnull,
    case when a.atthasdef then pg_catalog.pg_get_expr(ad.adbin, ad.adrelid)::text end
        as default_expression
from pg_catalog.pg_attribute a
left join pg_catalog.pg_attrdef ad on ad.adrelid = a.attrelid and ad.adnum = a.attnum
cross join lateral (
    with recursive chain(type_oid, typmod, depth) as (
        select a.atttypid, a.atttypmod, 0
        union all
        select t.typbasetype, t.typtypmod, c.depth + 1
        from chain c
        join pg_catalog.pg_type t on t.oid = c.type_oid
        where t.typtype = 'd' and c.depth < 64
    )
    select c.type_oid as base_type_oid, c.typmod as base_typmod
    from chain c
    order by c.depth desc
    limit 1
) b
where a.attrelid = $1::int8::oid
  and a.attnum > 0
  and not a.attisdropped
  and a.attgenerated = ''
order by a.attnum";

/// The primary key of the table, else of its declarative-partition parent, with its
/// deferrability; mirrors `etl.describe_table_identity`.
const PRIMARY_KEY_SQL: &str = "
with direct_parent as (
    select i.inhparent as parent_oid
    from pg_catalog.pg_inherits i
    join pg_catalog.pg_class c on c.oid = i.inhrelid
    where i.inhrelid = $1::int8::oid and c.relispartition
    order by i.inhseqno
    limit 1
), own as (
    select con.conkey, con.condeferrable
    from pg_catalog.pg_constraint con
    where con.conrelid = $1::int8::oid and con.contype = 'p'
), parent as (
    select con.conkey, con.condeferrable
    from direct_parent dp
    join pg_catalog.pg_constraint con on con.conrelid = dp.parent_oid and con.contype = 'p'
    where not exists (select 1 from own)
), effective as (
    select * from own union all select * from parent
)
select
    coalesce(
        (select array_agg(x.attnum::int4 order by x.n)
         from effective e cross join lateral unnest(e.conkey) with ordinality as x(attnum, n)),
        '{}'::int4[]
    ) as attnums,
    coalesce((select bool_or(e.condeferrable) from effective e), false) as deferrable";

fn oid(value: i64, what: &str) -> Result<u32, sqlx::Error> {
    u32::try_from(value).map_err(|_| sqlx::Error::Protocol(format!("{what} {value} is not an oid")))
}

/// Read the catalog data of the table with oid `table_oid` (columns, primary key and its
/// deferrability), with whatever snapshot the connection's transaction has.
pub(crate) async fn read_catalog_table(
    conn: &mut PgConnection,
    table_oid: i64,
) -> Result<CatalogTable, sqlx::Error> {
    let name = sqlx::query(TABLE_NAME_SQL)
        .bind(table_oid)
        .fetch_one(&mut *conn)
        .await?;
    let columns = sqlx::query(COLUMNS_SQL)
        .bind(table_oid)
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(|row| {
            Ok(CatalogColumn {
                attname: row.try_get("attname")?,
                attnum: row.try_get("attnum")?,
                atttypid: oid(row.try_get("atttypid")?, "type")?,
                atttypmod: row.try_get("atttypmod")?,
                formatted_type: row.try_get("formatted_type")?,
                base_type_oid: oid(row.try_get("base_type_oid")?, "type")?,
                base_typmod: row.try_get("base_typmod")?,
                base_formatted_type: row.try_get("base_formatted_type")?,
                attnotnull: row.try_get("attnotnull")?,
                default_expression: row.try_get("default_expression")?,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?;
    let pk = sqlx::query(PRIMARY_KEY_SQL)
        .bind(table_oid)
        .fetch_one(&mut *conn)
        .await?;
    Ok(CatalogTable {
        oid: oid(table_oid, "table")?,
        schema_name: name.try_get("schema_name")?,
        table_name: name.try_get("table_name")?,
        columns,
        primary_key_attnums: pk.try_get("attnums")?,
        primary_key_deferrable: pk.try_get("deferrable")?,
        replica_identity: name
            .try_get::<String, _>("relreplident")?
            .chars()
            .next()
            .unwrap_or('d'),
    })
}

/// A table of a publication, with its indexes and the columns the publication replicates.
#[derive(Debug, Clone)]
pub(crate) struct PublishedTable {
    pub table: CatalogTable,
    pub indexes: Vec<CatalogIndex>,
    /// The publication's column list (`pg_publication_tables.attnames`); every column of the
    /// table when the publication has no row for it by this name.
    pub published: Vec<String>,
}

/// Read every table of `publication` from the source catalogs in one read-only transaction.
pub(crate) async fn read_publication_tables(
    source_url: &str,
    publication: &str,
) -> Result<Vec<CatalogTable>, sqlx::Error> {
    Ok(read_publication(source_url, publication, false)
        .await?
        .into_iter()
        .map(|p| p.table)
        .collect())
}

/// [`read_publication_tables`], each table with its indexes and published columns.
pub(crate) async fn read_publication_tables_with_indexes(
    source_url: &str,
    publication: &str,
) -> Result<Vec<PublishedTable>, sqlx::Error> {
    read_publication(source_url, publication, true).await
}

async fn read_publication(
    source_url: &str,
    publication: &str,
    with_indexes: bool,
) -> Result<Vec<PublishedTable>, sqlx::Error> {
    let mut conn = PgConnection::connect(source_url).await?;
    let mut tx = conn.begin().await?;
    sqlx::query("set transaction read only")
        .execute(&mut *tx)
        .await?;
    for setting in PINNED_SETTINGS {
        sqlx::query(*setting).execute(&mut *tx).await?;
    }

    // etl's own query, which quotes `publication` as a literal.
    let table_oids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select t.oid::int8 from ({}) t",
        publication_table_ids_query(publication)
    )))
    .fetch_all(&mut *tx)
    .await?;

    let mut tables = Vec::with_capacity(table_oids.len());
    for table_oid in table_oids {
        let table = read_catalog_table(&mut tx, table_oid).await?;
        let (indexes, attnames) = if with_indexes {
            let attnames: Option<Option<Vec<String>>> = sqlx::query_scalar(
                "select attnames::text[] from pg_catalog.pg_publication_tables \
                 where pubname::text = $1 and schemaname::text = $2 and tablename::text = $3",
            )
            .bind(publication)
            .bind(&table.schema_name)
            .bind(&table.table_name)
            .fetch_optional(&mut *tx)
            .await?;
            (
                read_catalog_indexes(&mut tx, table_oid).await?,
                attnames.flatten(),
            )
        } else {
            (Vec::new(), None)
        };
        let published =
            attnames.unwrap_or_else(|| table.columns.iter().map(|c| c.attname.clone()).collect());
        tables.push(PublishedTable {
            table,
            indexes,
            published,
        });
    }
    tx.commit().await?;
    Ok(tables)
}

/// Store the union schema (see the module docs) of every table of `publication`, and the
/// `Ready` state for every one that is not `Ready` in etl's store: unknown tables, and tables a
/// table-sync attempt left in another state (`Init`, `Errored`, ...). `Ready` tables keep their
/// state but get their schema refreshed, so a table altered since the last start decodes with
/// its new columns.
///
/// Then, for every published table, drop this pipeline's idle table-sync slot if one exists. A
/// failed table-sync attempt creates that slot before it fails, and etl never runs table sync
/// for a `Ready` table again, so the slot would otherwise retain source WAL forever. This runs on
/// every start, independent of seeding, so a crash or failed drop is retried next start.
///
/// Fails, before writing anything, if the publication includes a table of schema `walle` or
/// `etl` (the system DB's own tables), or if a table's replayable versions cannot be unioned.
pub(crate) async fn seed_store<S>(
    store: &S,
    source_url: &str,
    publication: &str,
    pipeline_id: &str,
    registry: &dyn SchemaRegistry,
    source_id: &SourceId,
) -> Result<Seeded, SeedError>
where
    S: SchemaStore + StateStore,
{
    let tables = read_publication_tables(source_url, publication).await?;
    let internal: Vec<String> = tables
        .iter()
        .filter(|t| INTERNAL_SCHEMAS.contains(&t.schema_name.as_str()))
        .map(|t| format!("{}.{}", t.schema_name, t.table_name))
        .collect();
    if !internal.is_empty() {
        return Err(SeedError::InternalTables {
            publication: publication.to_owned(),
            tables: internal.join(", "),
        });
    }
    let resume = resume_position(apply_slot_progress(source_url, pipeline_id).await?)?;
    let unions = union_schemas(
        &tables,
        registry.history(source_id).await?,
        resume.as_ref(),
        source_id,
    )?;
    let published: Vec<TableId> = unions.iter().map(|u| u.schema.id).collect();
    let mut text_fallback = HashMap::new();
    let mut schemas = Vec::with_capacity(unions.len());
    for union in unions {
        if !union.text_fallback.is_empty() {
            text_fallback.insert(union.schema.id, union.text_fallback);
        }
        schemas.push(union.schema);
    }
    let readied = seed_tables(store, schemas.clone()).await?;
    drop_idle_table_sync_slots(source_url, pipeline_id, &published).await?;
    Ok(Seeded {
        readied,
        text_fallback,
        schemas,
    })
}

/// What [`seed_store`] did.
#[derive(Debug, Default)]
pub(crate) struct Seeded {
    /// Tables it set `Ready`.
    pub readied: Vec<TableId>,
    /// Per table, the columns seeded as `text` only by the union's type fallback.
    pub text_fallback: HashMap<TableId, BTreeSet<String>>,
    /// The schema seeded for each published table (in no particular order).
    pub schemas: Vec<TableSchema>,
}

/// The union schema of every table in `tables`, from `history` (every registered version of the
/// source) and the stream's resume position.
fn union_schemas(
    tables: &[CatalogTable],
    history: Vec<walle_core::schema::TableSchema>,
    resume: Option<&Position>,
    source_id: &SourceId,
) -> Result<Vec<UnionSchema>, SeedError> {
    let mut by_table: HashMap<(String, String), Vec<walle_core::schema::TableSchema>> =
        HashMap::new();
    for version in history {
        by_table
            .entry((version.namespace.clone(), version.table.clone()))
            .or_default()
            .push(version);
    }
    tables
        .iter()
        .map(|table| {
            let key = (table.schema_name.clone(), table.table_name.clone());
            let versions = by_table.get(&key).map_or(&[][..], Vec::as_slice);
            union_schema(table, &replayable(versions, resume)).map_err(|e| match e {
                UnionError::NameReused { table, column } => SeedError::NameReused {
                    source_id: source_id.clone(),
                    table,
                    column,
                },
                other => SeedError::Union(other),
            })
        })
        .collect()
}

/// The apply slot's progress, read in one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SlotProgress {
    confirmed_flush_lsn: i64,
    current_wal_lsn: i64,
}

/// Where the stream resumes, if anything there is still to replay: `None` when the slot does not
/// exist yet, or when its `confirmed_flush_lsn` has reached the current WAL position (nothing
/// pending, so no registered version can replay and the union is the catalog alone).
fn resume_position(progress: Option<SlotProgress>) -> Result<Option<Position>, SeedError> {
    let Some(progress) = progress else {
        return Ok(None);
    };
    if progress.confirmed_flush_lsn >= progress.current_wal_lsn {
        return Ok(None);
    }
    let lsn = u64::try_from(progress.confirmed_flush_lsn).map_err(|_| {
        SeedError::Slot(format!(
            "confirmed_flush_lsn {} out of range",
            progress.confirmed_flush_lsn
        ))
    })?;
    Ok(Some(Position::postgres(lsn, 0)))
}

/// The name of the pipeline's apply-worker replication slot.
pub(crate) fn apply_slot_name(pipeline_id: &str) -> Result<String, SeedError> {
    String::try_from(EtlReplicationSlot::for_apply_worker(pipeline_id))
        .map_err(|e| SeedError::Slot(e.to_string()))
}

/// Like [`apply_slot_name`], but a name over Postgres' length limit is returned as is. No such
/// slot exists, so looking it up finds nothing; the pipeline itself refuses to start with it.
pub(crate) fn apply_slot_name_lossy(pipeline_id: &str) -> String {
    use etl_postgres::slots::EtlReplicationSlotError::{InvalidSlotName, InvalidSlotNameLength};
    String::try_from(EtlReplicationSlot::for_apply_worker(pipeline_id)).unwrap_or_else(
        |e| match e {
            InvalidSlotNameLength(name) | InvalidSlotName(name) => name,
        },
    )
}

/// The apply worker's slot progress (read-only), or `None` when the slot does not exist yet.
async fn apply_slot_progress(
    source_url: &str,
    pipeline_id: &str,
) -> Result<Option<SlotProgress>, SeedError> {
    let slot = apply_slot_name(pipeline_id)?;
    let mut conn = PgConnection::connect(source_url).await?;
    let mut tx = conn.begin().await?;
    sqlx::query("set transaction read only")
        .execute(&mut *tx)
        .await?;
    let row: Option<(Option<i64>, i64)> = sqlx::query_as(
        "select (confirmed_flush_lsn - '0/0'::pg_catalog.pg_lsn)::int8,
                (pg_catalog.pg_current_wal_lsn() - '0/0'::pg_catalog.pg_lsn)::int8
         from pg_catalog.pg_replication_slots
         where slot_name = $1 and database = pg_catalog.current_database()",
    )
    .bind(slot)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(row.and_then(|(confirmed, current)| {
        confirmed.map(|confirmed_flush_lsn| SlotProgress {
            confirmed_flush_lsn,
            current_wal_lsn: current,
        })
    }))
}

/// Schemas of walle's log and etl's state store. Streaming their tables would feed walle's own
/// writes back into the stream.
const INTERNAL_SCHEMAS: &[&str] = &["walle", "etl"];

/// Drop this pipeline's table-sync slot for each of `tables`, if it exists in the source
/// database and is not in use. Idempotent.
async fn drop_idle_table_sync_slots(
    source_url: &str,
    pipeline_id: &str,
    tables: &[TableId],
) -> Result<(), SeedError> {
    let mut conn = PgConnection::connect(source_url).await?;
    for &id in tables {
        let slot = String::try_from(EtlReplicationSlot::for_table_sync_worker(pipeline_id, id))
            .map_err(|e| SeedError::Slot(e.to_string()))?;
        sqlx::query(
            "select pg_catalog.pg_drop_replication_slot(slot_name)
             from pg_catalog.pg_replication_slots
             where slot_name = $1 and not active and database = pg_catalog.current_database()",
        )
        .bind(slot)
        .execute(&mut conn)
        .await?;
    }
    Ok(())
}

/// The store half of [`seed_store`]: stores every schema and returns the tables it set `Ready`.
async fn seed_tables<S>(store: &S, schemas: Vec<TableSchema>) -> etl::error::EtlResult<Vec<TableId>>
where
    S: SchemaStore + StateStore,
{
    let states = store.get_table_states().await?;
    let mut seeded = Vec::new();
    for schema in schemas {
        let id = schema.id;
        // Schema first: a crash before the state write leaves the table not `Ready`, and the
        // next start seeds it again (the schema write is an upsert).
        store.store_table_schema(schema).await?;
        if matches!(states.get(&id), Some(TableState::Ready)) {
            continue;
        }
        store.update_table_state(id, TableState::Ready).await?;
        seeded.push(id);
    }
    Ok(seeded)
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SeedError {
    #[error("reading source catalogs: {0}")]
    Catalog(#[from] sqlx::Error),
    #[error("writing etl state: {0}")]
    Store(#[from] etl::error::EtlError),
    #[error("replication slot: {0}")]
    Slot(String),
    #[error("reading schema history: {0}")]
    Registry(#[from] SchemaError),
    #[error(transparent)]
    Union(UnionError),
    #[error(
        "column {column:?} of {table} was dropped and re-added under the same name while changes \
         from before the drop are still unacknowledged, and the reader cannot decode both. To \
         start with the current columns, run `walle schemas forget --source {source_id} --table \
         {table}` and start walle again; the pending changes of that table written before the \
         DDL may then decode into the wrong columns. To avoid this next time: with walle running \
         and caught up, stop writes to the table, stop walle, run the DDL, run `walle schemas \
         forget`, then start walle"
    )]
    NameReused {
        source_id: SourceId,
        table: String,
        column: String,
    },
    #[error(
        "publication {publication:?} includes walle's own tables ({tables}), which would feed \
         walle's writes back into the stream; publish only application tables (not FOR ALL \
         TABLES when the system DB is the source DB)"
    )]
    InternalTables { publication: String, tables: String },
}

#[cfg(test)]
mod tests {
    use etl::schema::Type;
    use walle_core::{Position, SourceId};

    use super::*;

    fn column(name: &str, attnum: i32, typ: u32, typmod: i32, formatted: &str) -> CatalogColumn {
        CatalogColumn {
            attname: name.into(),
            attnum,
            atttypid: typ,
            atttypmod: typmod,
            formatted_type: formatted.into(),
            base_type_oid: typ,
            base_typmod: typmod,
            base_formatted_type: formatted.into(),
            attnotnull: false,
            default_expression: None,
        }
    }

    fn table(columns: Vec<CatalogColumn>, pk: Vec<i32>) -> CatalogTable {
        CatalogTable {
            oid: 42,
            schema_name: "public".into(),
            table_name: "t".into(),
            columns,
            primary_key_attnums: pk,
            primary_key_deferrable: false,
            replica_identity: 'd',
        }
    }

    #[test]
    fn orders_columns_by_attnum_and_numbers_the_key_in_key_order() {
        let mut b = column("b", 3, 25, -1, "text");
        b.attnotnull = true;
        let a = column("a", 1, 23, -1, "integer");
        let schema = table_schema(table(vec![b, a], vec![3, 1]));

        assert_eq!(schema.id, TableId::new(42));
        assert_eq!(schema.name, TableName::new("public".into(), "t".into()));
        assert_eq!(schema.snapshot_id, SnapshotId::initial());
        assert!(!schema.primary_key_deferrable);
        assert_eq!(
            schema.column_schemas,
            vec![
                ColumnSchema::new("a".into(), Type::INT4, -1, 1, true).with_primary_key(2),
                ColumnSchema::new("b".into(), Type::TEXT, -1, 3, false).with_primary_key(1),
            ]
        );
    }

    #[test]
    fn keeps_type_oid_modifier_and_attnum_gaps() {
        let numeric = column("n", 2, 1700, 655_366, "numeric(10,2)");
        let ints = column("xs", 5, 1007, -1, "integer[]");
        let tstz = column("ts", 6, 1184, -1, "timestamp with time zone");
        let schema = table_schema(table(vec![numeric, ints, tstz], vec![]));

        let got: Vec<(&str, Type, i32, i32, bool)> = schema
            .column_schemas
            .iter()
            .map(|c| {
                (
                    c.name.as_str(),
                    c.typ.clone(),
                    c.modifier,
                    c.ordinal_position,
                    c.primary_key(),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                ("n", Type::NUMERIC, 655_366, 2, false),
                ("xs", Type::INT4_ARRAY, -1, 5, false),
                ("ts", Type::TIMESTAMPTZ, -1, 6, false),
            ]
        );
        assert!(!schema.has_primary_keys());
    }

    #[test]
    fn unknown_types_fall_back_to_text_like_etl() {
        let schema = table_schema(table(vec![column("e", 1, 99_999, -1, "my_enum")], vec![]));
        assert_eq!(schema.column_schemas[0].typ, Type::TEXT);
    }

    #[test]
    fn built_in_defaults_are_kept_and_unreproducible_ones_dropped() {
        let mut kept = column("k", 1, 23, -1, "integer");
        kept.default_expression = Some("7".into());
        // A user type replicated as text whose default is not a literal of its own type.
        let mut dropped = column("d", 2, 99_999, -1, "my_enum");
        dropped.default_expression = Some("f()".into());
        let schema = table_schema(table(vec![kept, dropped], vec![]));

        assert_eq!(
            schema.column_schemas[0].default_expression.as_deref(),
            Some("7")
        );
        assert_eq!(schema.column_schemas[1].default_expression, None);
    }

    #[tokio::test]
    async fn refreshes_every_schema_and_readies_the_rest() {
        use etl::{error::ErrorKind, etl_error, store::MemoryStore, store::TableRetryPolicy};

        let store = MemoryStore::new();
        let errored = TableState::Errored {
            reason: "table sync failed".into(),
            solution: None,
            retry_policy: TableRetryPolicy::NoRetry,
            source_err: etl_error!(ErrorKind::SourceSchemaError, "schema \"etl\" missing"),
        };
        store
            .update_table_states(vec![
                (TableId::new(7), TableState::Init),
                (TableId::new(8), errored),
                (TableId::new(9), TableState::Ready),
            ])
            .await
            .expect("states");
        let with_oid = |oid: u32, name: &str| {
            let mut t = table(vec![column(name, 1, 23, -1, "integer")], vec![1]);
            t.oid = oid;
            t
        };
        // The Ready table's stored schema predates DDL; the catalog read must replace it, or
        // etl fails on the table's next RELATION message.
        store
            .store_table_schema(table_schema(with_oid(9, "old")))
            .await
            .expect("schema");
        let catalog = vec![
            with_oid(7, "a"),
            with_oid(8, "a"),
            with_oid(9, "new"),
            with_oid(42, "a"),
        ];

        let seeded = seed_tables(&store, catalog.iter().cloned().map(table_schema).collect())
            .await
            .expect("seed");

        let ids = |oids: &[u32]| oids.iter().map(|&o| TableId::new(o)).collect::<Vec<_>>();
        assert_eq!(seeded, ids(&[7, 8, 42]));
        let states = store.get_table_states().await.expect("states");
        for id in ids(&[7, 8, 9, 42]) {
            assert!(
                matches!(states.get(&id), Some(TableState::Ready)),
                "{id}: {:?}",
                states.get(&id)
            );
        }
        let mut schemas: Vec<TableSchema> = store
            .get_table_schemas()
            .await
            .expect("schemas")
            .iter()
            .map(|s| (**s).clone())
            .collect();
        schemas.sort_by_key(|s| s.id);
        let mut expected: Vec<TableSchema> = catalog.into_iter().map(table_schema).collect();
        expected.sort_by_key(|s| s.id);
        assert_eq!(schemas, expected);
    }

    /// `b` was dropped and re-added: the catalog has it at attnum 4, the registered version at 3.
    fn reused_name() -> (Vec<CatalogTable>, Vec<walle_core::schema::TableSchema>) {
        let catalog = table(
            vec![
                column("id", 1, 23, -1, "integer"),
                column("b", 4, 25, -1, "text"),
            ],
            vec![1],
        );
        let registered = walle_core::schema::TableSchema {
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "t".into(),
            version: 1,
            columns: ["id", "b"]
                .iter()
                .zip([(1, 23), (3, 25)])
                .map(|(name, (attnum, oid))| walle_core::schema::Column {
                    name: (*name).into(),
                    type_name: "x".into(),
                    nullable: true,
                    key_ordinal: None,
                    source: serde_json::json!({"attnum": attnum, "type_oid": oid, "typmod": -1}),
                })
                .collect(),
            first_position: Position::postgres(10, 0),
            last_position: Position::postgres(10, 0),
        };
        (vec![catalog], vec![registered])
    }

    #[test]
    fn nothing_pending_on_the_slot_means_catalog_only() {
        let progress = |confirmed, current| {
            Some(SlotProgress {
                confirmed_flush_lsn: confirmed,
                current_wal_lsn: current,
            })
        };
        assert_eq!(resume_position(None).unwrap(), None);
        assert_eq!(resume_position(progress(50, 50)).unwrap(), None);
        assert_eq!(resume_position(progress(60, 50)).unwrap(), None);
        assert_eq!(
            resume_position(progress(40, 50)).unwrap(),
            Some(Position::postgres(40, 0))
        );

        let source = SourceId::from("src");
        let (tables, history) = reused_name();
        let unions = union_schemas(&tables, history.clone(), None, &source).expect("union");
        assert_eq!(unions[0].schema, table_schema(tables[0].clone()));

        // With changes pending the reused name is refused, naming the escape command.
        let pending = resume_position(progress(40, 50)).unwrap();
        let err = union_schemas(&tables, history, pending.as_ref(), &source)
            .expect_err("reused name")
            .to_string();
        assert!(
            err.contains("walle schemas forget --source src --table public.t"),
            "{err}"
        );
    }

    #[test]
    fn carries_primary_key_deferrability() {
        let mut t = table(vec![column("a", 1, 23, -1, "integer")], vec![1]);
        t.primary_key_deferrable = true;
        assert!(table_schema(t).primary_key_deferrable);
    }
}

/// Compares the seed with what etl itself stores, using etl's real source helpers in a
/// throwaway database of the container (never a database a walle source test streams from).
#[cfg(test)]
mod etl_parity {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use etl::{config::PipelineConfig, pipeline::Pipeline, store::PostgresStore};
    use sqlx::{Connection, PgConnection};
    use walle_core::{Change, SourceId, emit::Emitter};
    use walle_testkit::pg::PgContainer;

    use super::*;
    use crate::destination::WalleDestination;

    struct Discard;

    impl Emitter for Discard {
        fn dispatch(&self, _batch: Vec<Change>) -> walle_core::emit::EmitFuture {
            Box::pin(async { Ok(()) })
        }

        fn dispatch_as(&self, _writer: &str, batch: Vec<Change>) -> walle_core::emit::EmitFuture {
            self.dispatch(batch)
        }

        fn epoch(&self) -> u64 {
            1
        }

        fn fence(&self, _writers: &[&str]) -> walle_core::emit::EmitFuture {
            Box::pin(async { Ok(()) })
        }

        fn reset(&self) {}
    }

    const TABLE: &str = "create table parity(
        id int primary key,
        note text,
        xs int[],
        amount numeric(10,2) not null default 0,
        at timestamptz default now()
    );
    create publication parity_pub for table parity;";

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn seeded_schema_matches_etl_describe() {
        let pg = PgContainer::start().await;
        pg.create_db("etl_parity").await;
        pg.create_db("etl_parity_sys").await;
        let src = pg.url("etl_parity");
        let sys = pg.url("etl_parity_sys");
        let mut conn = PgConnection::connect(&src).await.expect("connect");
        sqlx::raw_sql(TABLE)
            .execute(&mut conn)
            .await
            .expect("create table");

        // Default etl: source migrations on, so its table sync describes the table through
        // `etl.describe_table_schema` and stores the result.
        let mut config = test_config(&src, &sys);
        config.run_source_migrations = true;
        let store = PostgresStore::new(config.id.clone(), config.store_pg_connection().clone())
            .await
            .expect("store");
        let destination = WalleDestination::new(
            SourceId::from("parity"),
            Arc::new(Discard),
            Arc::new(walle_testkit::MemorySchemaRegistry::new()),
        );
        let mut pipeline = Pipeline::new(config, store.clone(), destination);
        pipeline.start().await.expect("start");

        let deadline = Instant::now() + Duration::from_secs(30);
        let from_etl = loop {
            let schemas = store.get_table_schemas().await.expect("schemas");
            if let Some(schema) = schemas.first() {
                break (**schema).clone();
            }
            assert!(Instant::now() < deadline, "etl stored no schema");
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        pipeline.shutdown_and_wait().await.expect("shutdown");

        let tables = read_publication_tables(&src, "parity_pub")
            .await
            .expect("read catalogs");
        assert_eq!(tables.len(), 1);
        let seeded = table_schema(tables.into_iter().next().unwrap());
        assert_eq!(seeded, from_etl);
    }

    /// walle's own config (no copy, etl state in `sys`), apart from the migrations switch.
    fn test_config(src: &str, sys: &str) -> PipelineConfig {
        crate::source::PostgresSource::new(
            crate::PostgresSourceConfig {
                source_id: SourceId::from("parity"),
                connection_url: src.into(),
                publication: "parity_pub".into(),
                system_db_url: sys.into(),
                pipeline_id: "parity".into(),
                batch_max_fill_ms: 50,
                max_in_flight: crate::PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
                memory_backpressure: None,
            },
            Arc::new(walle_testkit::MemorySchemaRegistry::new()),
        )
        .pipeline_config()
        .expect("config")
    }
}

/// Leftover table-sync slots are cleaned up on every start, not only when a table is seeded.
#[cfg(test)]
mod slot_cleanup {
    use etl::store::PostgresStore;
    use sqlx::{Connection, PgConnection};
    use walle_testkit::pg::PgContainer;

    use super::*;

    async fn slot_names(conn: &mut PgConnection) -> Vec<String> {
        sqlx::query_scalar("select slot_name::text from pg_replication_slots order by 1")
            .fetch_all(conn)
            .await
            .expect("list slots")
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn drops_leftover_table_sync_slot_of_a_ready_table() {
        let pg = PgContainer::start().await;
        pg.create_db("slots_src").await;
        pg.create_db("slots_sys").await;
        let src = pg.url("slots_src");
        let mut conn = PgConnection::connect(&src).await.expect("connect");
        sqlx::raw_sql(
            "create table t(id int primary key); create publication slots_pub for table t;",
        )
        .execute(&mut conn)
        .await
        .expect("create table");
        let store = PostgresStore::new(
            "slots",
            crate::source::pg_connection(&pg.url("slots_sys")).expect("sys url"),
        )
        .await
        .expect("store");

        // First start: the table becomes Ready.
        let registry = walle_testkit::MemorySchemaRegistry::new();
        let source_id = walle_core::SourceId::from("slots");
        let seeded = seed_store(&store, &src, "slots_pub", "slots", &registry, &source_id)
            .await
            .expect("first seed")
            .readied;
        assert_eq!(seeded.len(), 1);
        let table_id = seeded[0];

        // A table-sync attempt's leftover slot for that (now Ready) table, plus a slot that is
        // not etl's and must survive.
        let leftover =
            String::try_from(EtlReplicationSlot::for_table_sync_worker("slots", table_id))
                .expect("slot name");
        for slot in [leftover.as_str(), "unrelated_slot"] {
            sqlx::query("select pg_create_logical_replication_slot($1, 'pgoutput')")
                .bind(slot)
                .execute(&mut conn)
                .await
                .expect("create slot");
        }
        let mut before = vec![leftover.clone(), "unrelated_slot".to_owned()];
        before.sort();
        assert_eq!(slot_names(&mut conn).await, before);

        // Next start: nothing to seed, but the leftover slot is dropped anyway.
        let seeded = seed_store(&store, &src, "slots_pub", "slots", &registry, &source_id)
            .await
            .expect("second seed")
            .readied;
        assert!(seeded.is_empty(), "{seeded:?}");
        assert_eq!(
            slot_names(&mut conn).await,
            vec!["unrelated_slot".to_owned()]
        );
    }
}

/// A publication that includes walle's or etl's own tables would feed walle's writes back into
/// the stream (system DB == source DB, or `FOR ALL TABLES`).
#[cfg(test)]
mod internal_tables {
    use std::sync::Arc;
    use std::time::Duration;

    use etl::store::PostgresStore;
    use sqlx::{Connection, PgConnection};
    use tokio_util::sync::CancellationToken;
    use walle_core::{Change, SourceId, emit::Emitter, source::Source};
    use walle_testkit::pg::PgContainer;

    use super::*;

    struct Discard;

    impl Emitter for Discard {
        fn dispatch(&self, _batch: Vec<Change>) -> walle_core::emit::EmitFuture {
            Box::pin(async { Ok(()) })
        }

        fn dispatch_as(&self, _writer: &str, batch: Vec<Change>) -> walle_core::emit::EmitFuture {
            self.dispatch(batch)
        }

        fn epoch(&self) -> u64 {
            1
        }

        fn fence(&self, _writers: &[&str]) -> walle_core::emit::EmitFuture {
            Box::pin(async { Ok(()) })
        }

        fn reset(&self) {}
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn refuses_a_publication_with_walle_tables() {
        let pg = PgContainer::start().await;
        pg.create_db("loop_src").await;
        let src = pg.url("loop_src");
        let mut conn = PgConnection::connect(&src).await.expect("connect");
        sqlx::raw_sql(
            "create table t(id int primary key); \
             create schema walle; create table walle.log_batches(id int primary key); \
             create publication loop_pub for all tables;",
        )
        .execute(&mut conn)
        .await
        .expect("create tables");

        // The source DB doubles as the system DB.
        let source = crate::source::PostgresSource::new(
            crate::PostgresSourceConfig {
                source_id: SourceId::from("loop"),
                connection_url: src.clone(),
                publication: "loop_pub".into(),
                system_db_url: src.clone(),
                pipeline_id: "loop".into(),
                batch_max_fill_ms: 50,
                max_in_flight: crate::PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
                memory_backpressure: None,
            },
            Arc::new(walle_testkit::MemorySchemaRegistry::new()),
        );
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            source.run(Arc::new(Discard), CancellationToken::new()),
        )
        .await
        .expect("start fails promptly");
        let err = result
            .expect_err("start refuses the publication")
            .to_string();
        assert!(err.contains("walle.log_batches"), "{err}");
        assert!(!err.contains("public.t"), "{err}");

        // Nothing was seeded.
        let store = PostgresStore::new("loop", crate::source::pg_connection(&src).expect("url"))
            .await
            .expect("store");
        assert!(store.get_table_states().await.expect("states").is_empty());
    }
}

/// A dropped-and-re-added column is refused only while the apply slot has something pending.
#[cfg(test)]
mod pending {
    use etl::store::MemoryStore;
    use sqlx::{Connection, PgConnection};
    use walle_core::schema::{NewSchema, SchemaRegistry};
    use walle_testkit::pg::PgContainer;

    use super::*;

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn reused_name_is_refused_only_while_changes_are_pending() {
        let pg = PgContainer::start().await;
        pg.create_db("pending_src").await;
        let src = pg.url("pending_src");
        let mut conn = PgConnection::connect(&src).await.expect("connect");
        sqlx::raw_sql(
            "create table t(id int primary key, b text); \
             create publication pending_pub for table t;",
        )
        .execute(&mut conn)
        .await
        .expect("create table");
        let registry = walle_testkit::MemorySchemaRegistry::new();
        let source_id = SourceId::from("pending");
        // The version the stream showed before the DDL: `b` at attnum 2.
        let tables = read_publication_tables(&src, "pending_pub")
            .await
            .expect("catalog");
        let before = union_schema(&tables[0], &[]).expect("union").schema;
        let columns = before
            .column_schemas
            .iter()
            .map(|c| walle_core::schema::Column {
                name: c.name.clone(),
                type_name: c.typ.name().to_owned(),
                nullable: c.nullable,
                key_ordinal: None,
                source: serde_json::json!({
                    "attnum": c.ordinal_position, "type_oid": c.typ.oid(), "typmod": c.modifier,
                }),
            })
            .collect();
        registry
            .register(NewSchema {
                source_id: source_id.clone(),
                namespace: "public".into(),
                table: "t".into(),
                columns,
                first_position: Position::postgres(1, 0),
            })
            .await
            .expect("register");

        // The reader's slot (as etl names it), then the DDL: `b` comes back at attnum 3, in WAL
        // the slot has not confirmed.
        let slot = String::try_from(EtlReplicationSlot::for_apply_worker("pending")).unwrap();
        sqlx::query("select pg_create_logical_replication_slot($1, 'pgoutput')")
            .bind(&slot)
            .execute(&mut conn)
            .await
            .expect("create slot");
        sqlx::raw_sql("alter table t drop column b; alter table t add column b text;")
            .execute(&mut conn)
            .await
            .expect("ddl");

        let store = MemoryStore::new();
        let err = seed_store(
            &store,
            &src,
            "pending_pub",
            "pending",
            &registry,
            &source_id,
        )
        .await
        .expect_err("pending: refused");
        assert!(
            matches!(err, SeedError::NameReused { ref column, .. } if column == "b"),
            "{err}"
        );

        // Everything confirmed: the catalog alone is seeded.
        sqlx::query("select pg_replication_slot_advance($1, pg_current_wal_lsn())")
            .bind(&slot)
            .execute(&mut conn)
            .await
            .expect("advance slot");
        seed_store(
            &store,
            &src,
            "pending_pub",
            "pending",
            &registry,
            &source_id,
        )
        .await
        .expect("nothing pending: seeded");
        let seeded = store.get_table_schemas().await.expect("schemas");
        let tables = read_publication_tables(&src, "pending_pub")
            .await
            .expect("catalog");
        assert_eq!(*seeded[0], table_schema(tables[0].clone()));
    }
}
