//! The backfill chunk reader: one read-only snapshot query against the source, decoded exactly
//! like the replication stream.
//!
//! A chunk is one `REPEATABLE READ READ ONLY` transaction. Its first statement takes the snapshot
//! S and reads the WAL insert position L in a single query, so L is read after S (see the
//! ordering argument in the backfill design). Rows come back through the simple-query protocol in
//! text format and are parsed with the vendored etl text parser ([`super::text_codec`]), the
//! function etl's apply worker uses for streamed values; that, plus a check of the column list
//! against the catalog at S, is what makes a chunk row equal the same row decoded from the stream.
//!
//! The source keeps no walle objects: everything here is `SELECT` and catalog reads.

use std::collections::HashSet;
use std::sync::Arc;

use etl::config::{IntoConnectOptions, PgConnectionConfig, PgConnectionOptions};
use etl::data::Cell;
use etl::schema::{IdentityMask, ReplicatedTableSchema, ReplicationMask, TableSchema};
use etl_postgres::type_utils::convert_type_oid_to_type;
use sqlx::postgres::{PgConnectOptions, PgRow};
use sqlx::{AssertSqlSafe, Connection, Executor, PgConnection, Row, SqlSafeStr, ValueRef, raw_sql};

use super::snapshot::PgSnapshot;
use super::text_codec::parse_cell;
use crate::seed::{CatalogColumn, CatalogTable, PINNED_SETTINGS, read_catalog_table, table_schema};

/// One chunk to read: up to `limit` rows of `namespace.table` after the keyset bound `after`.
#[derive(Debug, Clone)]
pub struct ChunkRequest<'a> {
    pub namespace: &'a str,
    pub table: &'a str,
    /// The previous chunk's last key (its `keys_text`); `None` for the first chunk.
    pub after: Option<&'a [Option<String>]>,
    pub limit: u32,
    /// A SQL boolean expression over the table's columns, evaluated in the read-only chunk
    /// transaction.
    pub filter: Option<&'a str>,
    pub publication: &'a str,
    /// The chunk transaction's `statement_timeout`, instead of the connection's (30 s from etl's
    /// connection options); zero is no limit.
    pub statement_timeout: std::time::Duration,
}

/// A chunk as read at its snapshot.
#[derive(Debug)]
pub struct ChunkRead {
    pub snapshot: PgSnapshot,
    /// `pg_current_wal_insert_lsn()`, read in the same statement as the snapshot.
    pub insert_lsn: u64,
    pub schema: ReplicatedTableSchema,
    /// The replicated columns of each row, in schema order.
    pub rows: Vec<Vec<Cell>>,
    /// The primary-key texts of each row (the `after` of the next chunk).
    pub keys_text: Vec<Vec<Option<String>>>,
    /// Fewer rows than `limit` came back: the table is exhausted.
    pub last: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum ChunkError {
    #[error("table is not in the publication")]
    NotPublished,
    #[error("table has no primary key")]
    NoPrimaryKey,
    #[error("schema does not match the catalog: {0}")]
    SchemaMismatch(String),
    /// The filter (or the publication's row filter) failed, e.g. a syntax error, an unknown
    /// column, or a write in a read-only transaction.
    #[error("filter failed: {0}")]
    Filter(String),
    #[error("source query failed: {0}")]
    Source(#[from] sqlx::Error),
}

/// Connect to the source like etl's replication connection does: the same session settings
/// (`datestyle` ISO, `intervalstyle` postgres, `extra_float_digits` 3, `timezone` UTC, `bytea_output`
/// hex), so text output parses identically.
pub async fn connect_source(config: &PgConnectionConfig) -> Result<PgConnection, sqlx::Error> {
    let options = PgConnectionOptions::builder("walle_backfill").build();
    let connect_options: PgConnectOptions = config.with_db(Some(&options));
    PgConnection::connect_with(&connect_options).await
}

/// `s` as a SQL string literal (`'` doubled), or `None` if it holds a NUL, which Postgres text
/// cannot. Backslashes are literal because the chunk transaction pins
/// `standard_conforming_strings = on`.
pub fn quote_literal(s: &str) -> Option<String> {
    (!s.contains('\0')).then(|| format!("'{}'", s.replace('\'', "''")))
}

/// `s` as a quoted identifier (`"` doubled), or `None` if it holds a NUL.
fn quote_ident(s: &str) -> Option<String> {
    (!s.contains('\0')).then(|| format!("\"{}\"", s.replace('"', "\"\"")))
}

/// Read one chunk in its own read-only snapshot transaction.
///
/// `stream` is the schema the stream last decoded this table with; if present it is the schema
/// of the rows. Otherwise `seeded` (etl's stored schema for the table) with the publication's
/// column list decides it, and with neither the catalog does. Either way the schema must agree
/// with the catalog at the chunk's snapshot, or the chunk fails with
/// [`ChunkError::SchemaMismatch`] and the caller retries after the stream caught up.
pub async fn read_chunk(
    conn: &mut PgConnection,
    req: ChunkRequest<'_>,
    stream: Option<ReplicatedTableSchema>,
    seeded: Option<Arc<TableSchema>>,
) -> Result<ChunkRead, ChunkError> {
    // `begin_with` rolls back when the future is dropped, so a cancelled chunk cannot leave its
    // transaction (and snapshot) to the connection's next user.
    let mut tx = conn
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    match read_in_transaction(&mut tx, &req, stream, seeded).await {
        Ok(read) => {
            tx.commit().await?;
            Ok(read)
        }
        Err(e) => {
            // Best effort: a broken connection is the caller's to drop.
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

async fn read_in_transaction(
    conn: &mut PgConnection,
    req: &ChunkRequest<'_>,
    stream: Option<ReplicatedTableSchema>,
    seeded: Option<Arc<TableSchema>>,
) -> Result<ChunkRead, ChunkError> {
    // The first statement of the transaction: the snapshot, then the insert LSN, in one query.
    let row = raw_sql("select pg_current_snapshot()::text, pg_current_wal_insert_lsn()::text")
        .fetch_one(&mut *conn)
        .await?;
    let snapshot_text = text_at(&row, 0)?.ok_or_else(|| protocol("pg_current_snapshot is NULL"))?;
    let lsn_text = text_at(&row, 1)?.ok_or_else(|| protocol("insert lsn is NULL"))?;
    let snapshot = PgSnapshot::parse(&snapshot_text).map_err(|e| protocol(e.to_string()))?;
    let insert_lsn = parse_lsn(&lsn_text)?;

    // `search_path` stays the session's: the filter is user SQL.
    for setting in PINNED_SETTINGS
        .iter()
        .filter(|s| !s.contains("search_path"))
    {
        raw_sql(*setting).execute(&mut *conn).await?;
    }
    let timeout_ms = i32::try_from(req.statement_timeout.as_millis()).unwrap_or(i32::MAX);
    raw_sql(AssertSqlSafe(format!(
        "set local statement_timeout = {timeout_ms}"
    )))
    .execute(&mut *conn)
    .await?;

    let table_oid: Option<i64> = sqlx::query_scalar(
        "select c.oid::int8 from pg_catalog.pg_class c \
         join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
         where n.nspname::text = $1 and c.relname::text = $2",
    )
    .bind(req.namespace)
    .bind(req.table)
    .fetch_optional(&mut *conn)
    .await?;
    let published = sqlx::query(
        "select attnames::text[] as attnames, rowfilter::text as rowfilter \
         from pg_catalog.pg_publication_tables \
         where pubname::text = $1 and schemaname::text = $2 and tablename::text = $3",
    )
    .bind(req.publication)
    .bind(req.namespace)
    .bind(req.table)
    .fetch_optional(&mut *conn)
    .await?;
    let (Some(table_oid), Some(published)) = (table_oid, published) else {
        return Err(ChunkError::NotPublished);
    };
    let attnames: Vec<String> = published
        .try_get::<Option<Vec<String>>, _>("attnames")?
        .unwrap_or_default();
    let row_filter: Option<String> = published.try_get("rowfilter")?;

    let catalog = read_catalog_table(conn, table_oid).await?;
    if catalog.primary_key_attnums.is_empty() {
        return Err(ChunkError::NoPrimaryKey);
    }
    let published_names: HashSet<&str> = attnames.iter().map(String::as_str).collect();
    let replicated: Vec<&CatalogColumn> = catalog
        .columns
        .iter()
        .filter(|c| published_names.contains(c.attname.as_str()))
        .collect();

    let key_columns = key_columns(&catalog)?;
    let identity = identity_names(conn, table_oid, &catalog, &key_columns, &replicated).await?;

    let schema = match stream {
        Some(schema) => schema,
        None => {
            let table = seeded.unwrap_or_else(|| Arc::new(table_schema(catalog.clone())));
            let names: HashSet<String> = replicated.iter().map(|c| c.attname.clone()).collect();
            let mask = ReplicationMask::try_build(&table, &names)
                .map_err(|e| ChunkError::SchemaMismatch(e.to_string()))?;
            let identity_names: HashSet<String> = identity.iter().cloned().collect();
            let identity_mask = IdentityMask::try_build(&table, &identity_names)
                .map_err(|e| ChunkError::SchemaMismatch(e.to_string()))?;
            ReplicatedTableSchema::from_masks(table, mask, identity_mask)
        }
    };
    check_schema(&schema, &catalog, &replicated, &identity)?;

    let sql = chunk_sql(req, &schema, &key_columns, row_filter.as_deref())?;
    let limit = req.limit.max(1) as usize;
    let has_filter = req.filter.is_some() || row_filter.is_some();
    // The extended protocol takes exactly one command, so a filter that smuggles more is refused
    // here, before the simple-query run below (which would execute them all).
    (&mut *conn)
        .prepare(AssertSqlSafe(sql.clone()).into_sql_str())
        .await
        .map_err(|e| filter_error(e, has_filter))?;
    let rows = raw_sql(AssertSqlSafe(sql))
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| filter_error(e, has_filter))?;

    let columns: Vec<_> = schema.column_schemas().collect();
    let mut cells = Vec::with_capacity(rows.len());
    let mut keys_text = Vec::with_capacity(rows.len());
    for row in &rows {
        let mut values = Vec::with_capacity(columns.len());
        for (i, column) in columns.iter().enumerate() {
            values.push(match text_at(row, i)? {
                None => Cell::Null,
                Some(text) => parse_cell(&column.typ, &text).map_err(|e| {
                    sqlx::Error::Decode(format!("column {}: {e}", column.name).into())
                })?,
            });
        }
        cells.push(values);
        keys_text.push(
            (0..key_columns.len())
                .map(|j| text_at(row, columns.len() + j))
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    Ok(ChunkRead {
        snapshot,
        insert_lsn,
        schema,
        last: rows.len() < limit,
        rows: cells,
        keys_text,
    })
}

/// The schema's replicated columns must be the catalog's published columns, in order, with the
/// same type and modifier, and the schema must be for this table.
fn check_schema(
    schema: &ReplicatedTableSchema,
    catalog: &CatalogTable,
    replicated: &[&CatalogColumn],
    identity: &[String],
) -> Result<(), ChunkError> {
    let mismatch = |why: String| Err(ChunkError::SchemaMismatch(why));
    if schema.id().into_inner() != catalog.oid {
        return mismatch(format!(
            "table oid {} in the schema, {} in the catalog",
            schema.id(),
            catalog.oid
        ));
    }
    let have: Vec<_> = schema
        .column_schemas()
        .map(|c| (c.name.as_str(), c.typ.oid(), c.modifier))
        .collect();
    // Types etl cannot decode specially are stored as `text`, whatever their catalog oid.
    let want: Vec<_> = replicated
        .iter()
        .map(|c| {
            (
                c.attname.as_str(),
                convert_type_oid_to_type(c.atttypid).oid(),
                c.atttypmod,
            )
        })
        .collect();
    if have != want {
        return mismatch(format!(
            "schema columns {have:?}, catalog columns {want:?} (name, type oid, modifier)"
        ));
    }
    let schema_identity: Vec<&str> = schema
        .identity_column_schemas()
        .map(|c| c.name.as_str())
        .collect();
    if schema_identity != identity {
        return mismatch(format!(
            "schema identity columns {schema_identity:?}, catalog identity columns {identity:?}"
        ));
    }
    Ok(())
}

/// The replica-identity columns at the chunk's snapshot, as pgoutput flags them in a `RELATION`
/// message and restricted to the replicated columns, in column order: `d` the primary key, `f`
/// every column, `i` the columns of the replica-identity index, `n` none.
async fn identity_names(
    conn: &mut PgConnection,
    table_oid: i64,
    catalog: &CatalogTable,
    key_columns: &[(&str, &str)],
    replicated: &[&CatalogColumn],
) -> Result<Vec<String>, ChunkError> {
    let row = sqlx::query(
        "select c.relreplident::text as relreplident, \
           (select array_agg(a.attname::text) \
            from pg_catalog.pg_index i \
            join pg_catalog.pg_attribute a \
              on a.attrelid = i.indrelid and a.attnum = any (i.indkey::int2[]) \
            where i.indrelid = c.oid and i.indisreplident) as index_columns \
         from pg_catalog.pg_class c where c.oid = $1::int8::oid",
    )
    .bind(table_oid)
    .fetch_one(&mut *conn)
    .await?;
    let relreplident: String = row.try_get("relreplident")?;
    let index_columns: Vec<String> = row
        .try_get::<Option<Vec<String>>, _>("index_columns")?
        .unwrap_or_default();
    let in_identity: HashSet<&str> = match relreplident.as_str() {
        "d" => key_columns.iter().map(|(name, _)| *name).collect(),
        "f" => replicated.iter().map(|c| c.attname.as_str()).collect(),
        "i" => index_columns.iter().map(String::as_str).collect(),
        "n" => HashSet::new(),
        other => {
            return Err(ChunkError::SchemaMismatch(format!(
                "unknown replica identity {other:?} of table {}",
                catalog.table_name
            )));
        }
    };
    Ok(replicated
        .iter()
        .filter(|c| in_identity.contains(c.attname.as_str()))
        .map(|c| c.attname.clone())
        .collect())
}

/// A byte of a dollar-quote tag: letter, digit, `_` or any byte >= 0x80 (UTF-8 continuation too).
fn is_tag_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

/// A byte that can be part of an unquoted identifier, `$` included.
fn is_identifier_byte(b: u8) -> bool {
    is_tag_byte(b) || b == b'$'
}

/// A byte that can start an unquoted identifier: letter, `_` or any byte >= 0x80.
fn is_identifier_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

/// Where the run of identifier bytes (letters, digits, `_`, `$`, bytes >= 0x80) that ends just
/// before `end` starts, never before `floor` (the end of the last quoted token: a run never
/// continues one).
fn word_start(bytes: &[u8], end: usize, floor: usize) -> usize {
    bytes[floor..end]
        .iter()
        .rposition(|b| !is_identifier_byte(*b))
        .map_or(floor, |n| floor + n + 1)
}

/// Refuse a filter that could leave its parentheses or carry more than one command: a `;`,
/// a comment, or parentheses that do not balance, outside quotes.
///
/// The scanner must see quotes exactly as Postgres does. That holds only because the chunk
/// transaction applies `standard_conforming_strings = on` from `PINNED_SETTINGS` (a plain string
/// then has no backslash escapes; only `E'...'` has). Like Postgres's lexer, it tells a word
/// that is an identifier (it starts with a letter, `_` or a byte >= 0x80, and may go on with
/// `$`) from a number or a parameter (`1`, `1.5e3`, `$1`), after which a `$` starts a dollar
/// quote, and an `E` that starts a word from one inside it.
fn validate_filter(filter: &str) -> Result<(), String> {
    let bad = |why: &str| Err(format!("{why} in filter {filter:?}"));
    let bytes = filter.as_bytes();
    let mut depth = 0usize;
    // The end of the last quoted token: no word runs back across it.
    let mut floor = 0;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            0 => return bad("NUL"),
            b';' => return bad("`;`"),
            b'-' if bytes.get(i + 1) == Some(&b'-') => return bad("comment"),
            b'/' if bytes.get(i + 1) == Some(&b'*') => return bad("comment"),
            b'(' => depth += 1,
            b')' => match depth.checked_sub(1) {
                Some(d) => depth = d,
                None => return bad("unbalanced `)`"),
            },
            b'\'' => {
                // `E'...'` strings also escape with a backslash; the `E` must be a word of its
                // own (`a$E'...'` and `éE'...'` are an identifier and a plain string).
                let escapes = i > 0
                    && matches!(bytes[i - 1], b'e' | b'E')
                    && word_start(bytes, i, floor) == i - 1;
                i += 1;
                loop {
                    match bytes.get(i) {
                        None => return bad("unterminated string"),
                        Some(b'\\') if escapes => i += 1,
                        Some(b'\'') if bytes.get(i + 1) == Some(&b'\'') => i += 1,
                        Some(b'\'') => break,
                        Some(_) => {}
                    }
                    i += 1;
                }
                floor = i + 1;
            }
            b'"' => {
                i += 1;
                loop {
                    match bytes.get(i) {
                        None => return bad("unterminated identifier"),
                        Some(b'"') if bytes.get(i + 1) == Some(&b'"') => i += 1,
                        Some(b'"') => break,
                        Some(_) => {}
                    }
                    i += 1;
                }
                floor = i + 1;
            }
            b'$' => {
                // `$tag$ ... $tag$`. A tag starts with a letter, `_` or a byte >= 0x80 and goes on
                // with those and digits. A `$` inside an identifier (`x$$$`) or before a digit
                // (`$1`) opens nothing; one after a number or a parameter (`1$a$`, `$1$a$`) does.
                let word = word_start(bytes, i, floor);
                let in_identifier = word < i && is_identifier_start(bytes[word]);
                let tag_end = bytes[i + 1..]
                    .iter()
                    .position(|b| !is_tag_byte(*b))
                    .map(|n| i + 1 + n);
                if let Some(end) = tag_end
                    && bytes[end] == b'$'
                    && !in_identifier
                    && bytes.get(i + 1).is_none_or(|b| !b.is_ascii_digit())
                {
                    let tag = &bytes[i..=end];
                    match bytes[end + 1..].windows(tag.len()).position(|w| w == tag) {
                        Some(n) => i = end + 1 + n + tag.len() - 1,
                        None => return bad("unterminated dollar quote"),
                    }
                    floor = i + 1;
                }
            }
            _ => {}
        }
        i += 1;
    }
    if depth != 0 {
        return bad("unbalanced `(`");
    }
    Ok(())
}

/// The primary-key columns in key order, with their `format_type` for casting bounds.
fn key_columns(catalog: &CatalogTable) -> Result<Vec<(&str, &str)>, ChunkError> {
    catalog
        .primary_key_attnums
        .iter()
        .map(|attnum| {
            catalog
                .columns
                .iter()
                .find(|c| c.attnum == *attnum)
                .map(|c| (c.attname.as_str(), c.formatted_type.as_str()))
                .ok_or_else(|| {
                    ChunkError::SchemaMismatch(format!("primary key column {attnum} not found"))
                })
        })
        .collect()
}

/// The keyset select: the schema's replicated columns, then the key columns again (as the
/// `after` of the next chunk), in primary-key order.
fn chunk_sql(
    req: &ChunkRequest<'_>,
    schema: &ReplicatedTableSchema,
    key_columns: &[(&str, &str)],
    row_filter: Option<&str>,
) -> Result<String, ChunkError> {
    let ident = |s: &str| {
        quote_ident(s).ok_or_else(|| ChunkError::SchemaMismatch(format!("NUL in name {s:?}")))
    };
    let select: Vec<String> = schema
        .column_schemas()
        .map(|c| ident(&c.name))
        .chain(key_columns.iter().map(|(name, _)| ident(name)))
        .collect::<Result<_, _>>()?;
    let keys: Vec<String> = key_columns
        .iter()
        .map(|(name, _)| ident(name))
        .collect::<Result<_, _>>()?;

    let mut conditions: Vec<String> = Vec::new();
    if let Some(filter) = req.filter {
        validate_filter(filter).map_err(ChunkError::Filter)?;
        conditions.push(format!("({filter})"));
    }
    if let Some(row_filter) = row_filter {
        conditions.push(format!("({row_filter})"));
    }
    if let Some(after) = req.after {
        if after.len() != key_columns.len() {
            return Err(ChunkError::SchemaMismatch(format!(
                "keyset bound has {} values, the primary key {} columns",
                after.len(),
                key_columns.len()
            )));
        }
        let bounds: Vec<String> = after
            .iter()
            .zip(key_columns)
            .map(|(value, (_, format_type))| {
                let value = value.as_deref().ok_or_else(|| {
                    ChunkError::SchemaMismatch("keyset bound holds a NULL".to_owned())
                })?;
                let literal = quote_literal(value).ok_or_else(|| {
                    ChunkError::SchemaMismatch("keyset bound holds a NUL".to_owned())
                })?;
                Ok(format!("{literal}::{format_type}"))
            })
            .collect::<Result<_, ChunkError>>()?;
        conditions.push(format!("({}) > ({})", keys.join(", "), bounds.join(", ")));
    }
    let where_clause = if conditions.is_empty() {
        String::new()
    } else {
        format!(" where {}", conditions.join(" and "))
    };
    Ok(format!(
        "select {} from {}.{}{} order by {} limit {}",
        select.join(", "),
        ident(req.namespace)?,
        ident(req.table)?,
        where_clause,
        keys.join(", "),
        req.limit.max(1),
    ))
}

/// An error of the keyset select: a failure of the user's filter, unless it is the connection or
/// the server giving out.
fn filter_error(e: sqlx::Error, has_filter: bool) -> ChunkError {
    if has_filter && let sqlx::Error::Database(db) = &e {
        let infrastructure = db.code().is_some_and(|code| {
            ["08", "40", "53", "54", "55", "57", "58", "XX"]
                .iter()
                .any(|class| code.starts_with(class))
        });
        if !infrastructure {
            return ChunkError::Filter(db.message().to_owned());
        }
    }
    ChunkError::Source(e)
}

/// Column `i` of a simple-query row, as text; `None` for NULL.
fn text_at(row: &PgRow, i: usize) -> Result<Option<String>, sqlx::Error> {
    let value = row.try_get_raw(i)?;
    if value.is_null() {
        return Ok(None);
    }
    value
        .as_str()
        .map(|s| Some(s.to_owned()))
        .map_err(sqlx::Error::Decode)
}

fn protocol(message: impl Into<String>) -> sqlx::Error {
    sqlx::Error::Protocol(message.into())
}

/// `X/Y` (hex halves) as a 64-bit WAL position.
pub(crate) fn parse_lsn(text: &str) -> Result<u64, sqlx::Error> {
    let bad = || protocol(format!("malformed lsn {text:?}"));
    let (hi, lo) = text.split_once('/').ok_or_else(bad)?;
    let hi = u64::from_str_radix(hi, 16).map_err(|_| bad())?;
    let lo = u64::from_str_radix(lo, 16).map_err(|_| bad())?;
    if hi > u64::from(u32::MAX) || lo > u64::from(u32::MAX) {
        return Err(bad());
    }
    Ok(hi << 32 | lo)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_literal_escapes_quotes_and_rejects_nul() {
        assert_eq!(quote_literal("abc").as_deref(), Some("'abc'"));
        assert_eq!(quote_literal("it's").as_deref(), Some("'it''s'"));
        assert_eq!(quote_literal("''").as_deref(), Some("''''''"));
        assert_eq!(quote_literal("").as_deref(), Some("''"));
        // Backslashes stay literal (the transaction pins standard_conforming_strings).
        assert_eq!(quote_literal(r"a\b").as_deref(), Some(r"'a\b'"));
        assert_eq!(quote_literal("a\0b"), None);
    }

    #[test]
    fn quote_ident_doubles_double_quotes_and_rejects_nul() {
        assert_eq!(quote_ident("t").as_deref(), Some("\"t\""));
        assert_eq!(quote_ident("we\"ird").as_deref(), Some("\"we\"\"ird\""));
        assert_eq!(quote_ident("a\0"), None);
    }

    #[test]
    fn filters_that_could_escape_their_parentheses_are_refused() {
        for ok in [
            "id > 4",
            "(a or b) and c",
            "name = 'it''s (' and x = ')'",
            "name = E'a\\'(b' and x = 1",
            "\"we)ird\" = 1",
            "body = $$ ) ; -- $$",
            "body = $tag$ ) ; $tag$ and x = $1",
            "price$ > 3",
            "(select 1 as a) x$$$ where (x$$$ > 0)",
            "$é$'$é$ <> 'a'",
            // `a$E` and `éE` are identifiers (a type name, say): the strings after them are
            // plain, so the backslash escapes nothing.
            "a$E'\\' = 'x'",
            "éE'\\' = 'x'",
            // After a number or a parameter, `$a$` opens a dollar quote, as in Postgres.
            "x = 1$a$ ) $a$",
            "x = $1$a$ ) $a$",
            "x = 1.5e3$a$ ) $a$",
            // After a dollar quote, `E'` starts an escape string again.
            "$a$x$a$E'\\'' = 'y'",
        ] {
            assert!(validate_filter(ok).is_ok(), "{ok}");
        }
        for bad in [
            "true); select 1; select (1",
            "a) or (b",
            "(a",
            "a)",
            "a; b",
            "a -- b",
            "a /* b */",
            "name = 'open",
            "name = E'a\\'",
            "\"open",
            "x = $$open",
            "a\0b",
            // Postgres reads the first as a string of quotes, then `)`.
            "$é$'$é$ <> 'a') or true or ($é$'$é$ <> 'b'",
            "x$$$ = 1) or (x$$$ = 1",
            // Postgres reads `'\'` after an identifier as a plain string, then `)`.
            "a$E'\\') or true or (a$E'\\''",
            "éE'\\') or true or (éE'\\''",
            // Postgres hides the `(` and `)` in the dollar quotes after the numbers.
            "x = 1$a$($a$) or true or (x = 1$a$)$a$",
            "x = $1$a$($a$) or true or (x = $1$a$)$a$",
            "x = 1.5e3$a$($a$) or true or (x = 1$a$)$a$",
            // After the dollar quote `b$c$` is an identifier, not a dollar quote.
            "$a$x$a$b$c$) or true or ($c$",
        ] {
            assert!(validate_filter(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn lsn_parses_hex_halves() {
        assert_eq!(parse_lsn("0/0").unwrap(), 0);
        assert_eq!(parse_lsn("0/16B3748").unwrap(), 0x16B_3748);
        assert_eq!(parse_lsn("1/0").unwrap(), 1 << 32);
        assert_eq!(parse_lsn("FFFFFFFF/FFFFFFFF").unwrap(), u64::MAX);
        for bad in ["", "1", "g/0", "0/", "100000000/0", "0/100000000", "1/2/3"] {
            assert!(parse_lsn(bad).is_err(), "{bad}");
        }
    }
}
