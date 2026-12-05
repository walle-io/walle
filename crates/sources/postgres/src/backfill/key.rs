//! The key a backfill reads its table in: the columns of its keyset chunks (`order by`, the bound
//! of the next chunk) and of its follow-up chunks (`(<key columns>) in (...)`).
//!
//! Without a declaration it is the primary key, else the replica identity index. An operator can
//! declare one (`--key a,b`, API `key`): it must be exactly, in order, the key columns of a valid,
//! non-partial, non-expression, immediate unique btree index whose columns are all `NOT NULL`, so
//! the key is unique and totally ordered at every snapshot. walle never creates or alters an index:
//! everything here reads the catalogs.

use sqlx::{PgConnection, Row};
use walle_core::backfill::KeySource;

use super::chunk::ChunkError;
use crate::seed::{CatalogColumn, CatalogTable};

/// One index of a table, as `pg_index` describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CatalogIndex {
    pub oid: u32,
    pub name: String,
    /// The key columns' `attnum`s in index order (no `INCLUDE` columns); 0 for an expression.
    pub key_attnums: Vec<i32>,
    pub primary: bool,
    pub unique: bool,
    pub btree: bool,
    /// `indisvalid`, `indisready` and `indislive`: not being built or dropped, not a failed
    /// concurrent build.
    pub valid: bool,
    /// Uniqueness is checked at once (`indimmediate`), not deferred.
    pub immediate: bool,
    /// The index has a `WHERE` clause.
    pub partial: bool,
    /// The replica identity index (`indisreplident`).
    pub replica_identity: bool,
}

/// The key a backfill reads with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedKey {
    pub source: KeySource,
    /// `(attname, format_type)` per key column, in key order; the type casts key literals.
    pub columns: Vec<(String, String)>,
    /// The index that makes the key unique; `None` for a primary key inherited from a partition
    /// parent.
    pub index_oid: Option<u32>,
}

impl ResolvedKey {
    pub fn names(&self) -> Vec<String> {
        self.columns.iter().map(|(name, _)| name.clone()).collect()
    }
}

/// What a backfill asks of its key.
#[derive(Debug, Clone, Copy, Default)]
pub struct KeyRequest<'a> {
    /// Key columns the operator declared; `None` resolves them from the table.
    pub declared: Option<&'a [String]>,
    /// The key source the backfill recorded: a chunk whose key resolves to another fails with
    /// [`ChunkError::KeyChanged`]. `None` takes whatever resolves.
    pub expected: Option<KeySource>,
    /// The key columns the backfill recorded; `None` while unknown (a backfill planned before
    /// key strategies existed), which checks the source alone.
    pub expected_columns: Option<&'a [String]>,
}

const INDEXES_SQL: &str = "
select
    i.indexrelid::int8 as oid,
    c.relname::text as name,
    array(
        select k.attnum::int4
        from unnest(i.indkey::int2[]) with ordinality as k(attnum, n)
        where k.n <= i.indnkeyatts
        order by k.n
    ) as key_attnums,
    i.indisprimary as is_primary,
    i.indisunique as is_unique,
    am.amname::text = 'btree' as btree,
    i.indisvalid and i.indisready and i.indislive as valid,
    i.indimmediate as immediate,
    i.indpred is not null as partial,
    i.indisreplident as replica_identity
from pg_catalog.pg_index i
join pg_catalog.pg_class c on c.oid = i.indexrelid
join pg_catalog.pg_am am on am.oid = c.relam
where i.indrelid = $1::int8::oid
order by i.indexrelid";

/// Every index of the table with oid `table_oid`, in oid order, with whatever snapshot the
/// connection's transaction has.
pub(crate) async fn read_catalog_indexes(
    conn: &mut PgConnection,
    table_oid: i64,
) -> Result<Vec<CatalogIndex>, sqlx::Error> {
    sqlx::query(INDEXES_SQL)
        .bind(table_oid)
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(|row| {
            let oid: i64 = row.try_get("oid")?;
            Ok(CatalogIndex {
                oid: u32::try_from(oid)
                    .map_err(|_| sqlx::Error::Protocol(format!("index {oid} is not an oid")))?,
                name: row.try_get("name")?,
                key_attnums: row.try_get("key_attnums")?,
                primary: row.try_get("is_primary")?,
                unique: row.try_get("is_unique")?,
                btree: row.try_get("btree")?,
                valid: row.try_get("valid")?,
                immediate: row.try_get("immediate")?,
                partial: row.try_get("partial")?,
                replica_identity: row.try_get("replica_identity")?,
            })
        })
        .collect()
}

/// The key of `catalog`: `declared` when given (or [`ChunkError::NoKey`] naming why that is not a
/// key), else the primary key, else the replica identity index, else [`ChunkError::NoKey`]. A
/// `REPLICA IDENTITY FULL` table without any of them is refused too: its rows have no key but the
/// whole row, so identical rows share one and a change to one copy would evict every copy from a
/// chunk, losing the survivors (page-range reads were tried and dropped for this, D14).
pub(crate) fn resolve_key(
    catalog: &CatalogTable,
    indexes: &[CatalogIndex],
    declared: Option<&[String]>,
) -> Result<ResolvedKey, ChunkError> {
    let table = format!("{}.{}", catalog.schema_name, catalog.table_name);
    if let Some(why) = keyless_changes(catalog, indexes) {
        return Err(ChunkError::NoKey(format!(
            "table {table} has {why}, so its changes carry no key and a backfill could not be \
             ordered against them; set a replica identity yourself with ALTER TABLE {table} \
             REPLICA IDENTITY USING INDEX <index> (a unique index over NOT NULL columns) or \
             ALTER TABLE {table} REPLICA IDENTITY FULL (walle never alters the source)"
        )));
    }
    if let Some(declared) = declared {
        return resolve_declared(catalog, indexes, declared, &table);
    }
    if !catalog.primary_key_attnums.is_empty() {
        let columns = catalog
            .primary_key_attnums
            .iter()
            .map(|attnum| {
                column(catalog, *attnum)
                    .map(|c| (c.attname.clone(), c.formatted_type.clone()))
                    .ok_or_else(|| {
                        ChunkError::SchemaMismatch(format!(
                            "primary key column {attnum} of {table} not found"
                        ))
                    })
            })
            .collect::<Result<_, _>>()?;
        return Ok(ResolvedKey {
            source: KeySource::PrimaryKey,
            columns,
            index_oid: indexes.iter().find(|i| i.primary).map(|i| i.oid),
        });
    }
    // Postgres requires the replica identity index to be unique, non-partial, immediate and over
    // NOT NULL columns; checked again all the same.
    if let Some(index) = indexes.iter().find(|i| i.replica_identity)
        && unusable(catalog, index).is_none()
    {
        return Ok(ResolvedKey {
            source: KeySource::ReplicaIdentity,
            columns: key_columns(catalog, index),
            index_oid: Some(index.oid),
        });
    }
    Err(ChunkError::NoKey(format!(
        "table {table} has no primary key or replica identity index; declare a unique key with \
         --key <columns> (a unique index over NOT NULL columns), or set one with ALTER TABLE \
         {table} REPLICA IDENTITY USING INDEX <index> (walle never alters the source)"
    )))
}

/// Why the table's changes (its replica identity) carry no key, or `None` when they do. Every
/// change of such a table has the same empty key, so the reconciler would treat any concurrent
/// write as touching every backfilled row and evict rows it never emits.
fn keyless_changes(catalog: &CatalogTable, indexes: &[CatalogIndex]) -> Option<&'static str> {
    match catalog.replica_identity {
        'n' => Some("REPLICA IDENTITY NOTHING"),
        'd' if catalog.primary_key_attnums.is_empty() => {
            Some("REPLICA IDENTITY DEFAULT without a primary key")
        }
        'i' if !indexes.iter().any(|i| i.replica_identity) => {
            Some("REPLICA IDENTITY USING INDEX, but its replica identity index is gone")
        }
        _ => None,
    }
}

/// Refuses a table whose publication column list (`published`, the replicated column names)
/// leaves out a column of its change key: the replica identity's columns (the primary key under
/// `DEFAULT`, the index's columns under `USING INDEX`) or, under `FULL`, the backfill's `key`.
/// Postgres 15+ accepts such a list on a publication that publishes only `insert`; the changes
/// would then key by the remaining identity columns (none, or not unique), and the reconciler
/// would evict rows that share them, never re-reading them.
pub(crate) fn check_identity_published(
    catalog: &CatalogTable,
    indexes: &[CatalogIndex],
    key: &ResolvedKey,
    published: &[String],
) -> Result<(), ChunkError> {
    let names = |attnums: &[i32]| -> Vec<String> {
        attnums
            .iter()
            .filter_map(|attnum| column(catalog, *attnum))
            .map(|c| c.attname.clone())
            .collect()
    };
    let (what, required) = match catalog.replica_identity {
        'd' => (
            "primary key (its replica identity)".to_owned(),
            names(&catalog.primary_key_attnums),
        ),
        'i' => match indexes.iter().find(|i| i.replica_identity) {
            Some(index) => (
                format!("replica identity index {}", index.name),
                names(&index.key_attnums),
            ),
            // Refused by `resolve_key` already.
            None => return Ok(()),
        },
        'f' => (
            format!(
                "{} (under REPLICA IDENTITY FULL its changes key by the published columns)",
                describe(key.source)
            ),
            key.names(),
        ),
        // `n`: refused by `resolve_key` already.
        _ => return Ok(()),
    };
    let missing: Vec<&str> = required
        .iter()
        .filter(|name| !published.contains(name))
        .map(String::as_str)
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let table = format!("{}.{}", catalog.schema_name, catalog.table_name);
    Err(ChunkError::NoKey(format!(
        "the publication's column list for table {table} leaves out {} of its {what} ({}), so \
         its changes carry no unique key and a backfill could lose rows; add the columns to the \
         publication's column list (ALTER PUBLICATION <publication> SET TABLE {table} \
         (<columns>)) or change its REPLICA IDENTITY to columns the publication replicates \
         (walle never alters the source)",
        missing.join(", "),
        required.join(", ")
    )))
}

fn resolve_declared(
    catalog: &CatalogTable,
    indexes: &[CatalogIndex],
    declared: &[String],
    table: &str,
) -> Result<ResolvedKey, ChunkError> {
    let refuse = |why: String| {
        Err(ChunkError::NoKey(format!(
            "declared key ({}) of table {table} cannot be used: {why}; it must be the key \
             columns, in order, of a valid, non-partial, immediate unique btree index over NOT \
             NULL columns",
            declared.join(", ")
        )))
    };
    if declared.is_empty() {
        return refuse("it names no column".into());
    }
    for (i, name) in declared.iter().enumerate() {
        if declared[..i].contains(name) {
            return refuse(format!("it names column {name} twice"));
        }
        if !catalog.columns.iter().any(|c| c.attname == *name) {
            return refuse(format!("{name} is not a column of the table"));
        }
    }
    let mut problems = Vec::new();
    for index in indexes {
        // `None` for an expression.
        let names: Vec<Option<&str>> = index
            .key_attnums
            .iter()
            .map(|attnum| column(catalog, *attnum).map(|c| c.attname.as_str()))
            .collect();
        if names.len() != declared.len() {
            continue;
        }
        let matches = names
            .iter()
            .zip(declared)
            .all(|(have, want)| have.is_none_or(|have| have == want));
        if !matches {
            let mut have: Vec<&str> = names.iter().flatten().copied().collect();
            let mut want: Vec<&str> = declared.iter().map(String::as_str).collect();
            have.sort_unstable();
            want.sort_unstable();
            if have == want {
                problems.push(format!(
                    "index {} has these columns in another order ({})",
                    index.name,
                    names
                        .iter()
                        .flatten()
                        .copied()
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            continue;
        }
        match unusable(catalog, index) {
            None => {
                return Ok(ResolvedKey {
                    source: KeySource::Declared,
                    columns: key_columns(catalog, index),
                    index_oid: Some(index.oid),
                });
            }
            Some(why) => problems.push(format!("index {} {why}", index.name)),
        }
    }
    if problems.is_empty() {
        refuse("no index has exactly these key columns".into())
    } else {
        refuse(problems.join("; "))
    }
}

/// Why `index` cannot key a backfill (the first failed condition), or `None` when it can.
fn unusable(catalog: &CatalogTable, index: &CatalogIndex) -> Option<String> {
    if !index.unique {
        return Some("is not unique".into());
    }
    if !index.btree {
        return Some("is not a btree index".into());
    }
    if !index.valid {
        return Some("is not valid (being built or dropped, or a failed concurrent build)".into());
    }
    if index.partial {
        return Some("is partial (it has a WHERE clause)".into());
    }
    if index.key_attnums.contains(&0) {
        return Some("is an expression index".into());
    }
    if !index.immediate {
        return Some("is deferrable".into());
    }
    for attnum in &index.key_attnums {
        match column(catalog, *attnum) {
            None => {
                return Some(format!(
                    "has column {attnum}, a generated or dropped column"
                ));
            }
            Some(c) if !c.attnotnull => {
                return Some(format!("is not a key: column {} is nullable", c.attname));
            }
            Some(_) => {}
        }
    }
    None
}

fn column(catalog: &CatalogTable, attnum: i32) -> Option<&CatalogColumn> {
    catalog.columns.iter().find(|c| c.attnum == attnum)
}

/// `(attname, format_type)` of the key columns of a usable `index`.
fn key_columns(catalog: &CatalogTable, index: &CatalogIndex) -> Vec<(String, String)> {
    index
        .key_attnums
        .iter()
        .filter_map(|attnum| column(catalog, *attnum))
        .map(|c| (c.attname.clone(), c.formatted_type.clone()))
        .collect()
}

fn describe(source: KeySource) -> &'static str {
    match source {
        KeySource::PrimaryKey => "primary key",
        KeySource::ReplicaIdentity => "replica identity index",
        KeySource::Declared => "declared key",
    }
}

/// `resolved` checked against what the backfill recorded ([`KeyRequest::expected`]): another key,
/// or none, is [`ChunkError::KeyChanged`].
pub(crate) fn check_key(
    resolved: Result<ResolvedKey, ChunkError>,
    key: &KeyRequest<'_>,
) -> Result<ResolvedKey, ChunkError> {
    let Some(expected) = key.expected else {
        return resolved;
    };
    let recorded = match key.expected_columns {
        Some(columns) => format!("the {} ({})", describe(expected), columns.join(", ")),
        None => format!("the {}", describe(expected)),
    };
    match resolved {
        Err(ChunkError::NoKey(why)) => Err(ChunkError::KeyChanged(format!(
            "the backfill reads in {recorded}, which no longer resolves: {why}"
        ))),
        Err(e) => Err(e),
        Ok(resolved) => {
            let names = resolved.names();
            if resolved.source == expected && key.expected_columns.is_none_or(|c| c == names) {
                Ok(resolved)
            } else {
                Err(ChunkError::KeyChanged(format!(
                    "the backfill reads in {recorded}, the table's key is now the {} ({})",
                    describe(resolved.source),
                    names.join(", ")
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(attnum: i32, name: &str, not_null: bool) -> CatalogColumn {
        CatalogColumn {
            attname: name.into(),
            attnum,
            atttypid: 23,
            atttypmod: -1,
            formatted_type: "integer".into(),
            base_type_oid: 23,
            base_typmod: -1,
            base_formatted_type: "integer".into(),
            attnotnull: not_null,
            default_expression: None,
        }
    }

    /// `s.t(a, b, c not null, n)`: `a`, `b` and `c` are NOT NULL, `n` is nullable. The replica
    /// identity is the default with a primary key, else FULL (so changes always carry a key).
    fn table(primary_key: &[i32]) -> CatalogTable {
        let identity = if primary_key.is_empty() { 'f' } else { 'd' };
        with_identity(primary_key, identity)
    }

    fn with_identity(primary_key: &[i32], replica_identity: char) -> CatalogTable {
        CatalogTable {
            oid: 1,
            schema_name: "s".into(),
            table_name: "t".into(),
            columns: vec![
                column(1, "a", true),
                column(2, "b", true),
                column(3, "c", true),
                column(4, "n", false),
            ],
            primary_key_attnums: primary_key.to_vec(),
            primary_key_deferrable: false,
            replica_identity,
        }
    }

    /// A valid, immediate, non-partial unique btree index over `key_attnums`.
    fn unique(oid: u32, name: &str, key_attnums: &[i32]) -> CatalogIndex {
        CatalogIndex {
            oid,
            name: name.into(),
            key_attnums: key_attnums.to_vec(),
            primary: false,
            unique: true,
            btree: true,
            valid: true,
            immediate: true,
            partial: false,
            replica_identity: false,
        }
    }

    fn names(cols: &[&str]) -> Vec<String> {
        cols.iter().map(|c| (*c).to_owned()).collect()
    }

    fn no_key(result: Result<ResolvedKey, ChunkError>) -> String {
        match result {
            Err(ChunkError::NoKey(message)) => message,
            other => panic!("expected NoKey, got {other:?}"),
        }
    }

    #[test]
    fn pk_wins_without_declaration() {
        let pk = CatalogIndex {
            primary: true,
            ..unique(10, "t_pkey", &[2, 1])
        };
        let identity = CatalogIndex {
            replica_identity: true,
            ..unique(11, "t_c_key", &[3])
        };
        let key = resolve_key(&table(&[2, 1]), &[identity, pk], None).unwrap();
        assert_eq!(key.source, KeySource::PrimaryKey);
        assert_eq!(key.names(), names(&["b", "a"]));
        assert_eq!(key.columns[0].1, "integer");
        assert_eq!(key.index_oid, Some(10));
    }

    #[test]
    fn replica_identity_index_is_used_without_pk() {
        let other = unique(10, "t_a_key", &[1]);
        let identity = CatalogIndex {
            replica_identity: true,
            ..unique(11, "t_c_b_key", &[3, 2])
        };
        let key = resolve_key(&with_identity(&[], 'i'), &[other, identity], None).unwrap();
        assert_eq!(key.source, KeySource::ReplicaIdentity);
        assert_eq!(key.names(), names(&["c", "b"]));
        assert_eq!(key.index_oid, Some(11));
    }

    #[test]
    fn declared_key_must_match_a_unique_not_null_index() {
        let cases: Vec<(&str, CatalogIndex, &[&str], &str)> = vec![
            (
                "a nullable column",
                unique(10, "t_a_n_key", &[1, 4]),
                &["a", "n"],
                "column n is nullable",
            ),
            (
                "a partial index",
                CatalogIndex {
                    partial: true,
                    ..unique(10, "t_a_key", &[1])
                },
                &["a"],
                "partial",
            ),
            (
                "an expression index",
                unique(10, "t_a_expr_key", &[1, 0]),
                &["a", "b"],
                "expression",
            ),
            (
                "a deferrable index",
                CatalogIndex {
                    immediate: false,
                    ..unique(10, "t_a_key", &[1])
                },
                &["a"],
                "deferrable",
            ),
            (
                "a non-unique index",
                CatalogIndex {
                    unique: false,
                    ..unique(10, "t_a_idx", &[1])
                },
                &["a"],
                "not unique",
            ),
            (
                "the right columns in the wrong order",
                unique(10, "t_a_b_key", &[1, 2]),
                &["b", "a"],
                "another order",
            ),
            (
                "an invalid index",
                CatalogIndex {
                    valid: false,
                    ..unique(10, "t_a_key", &[1])
                },
                &["a"],
                "not valid",
            ),
            (
                "a hash index",
                CatalogIndex {
                    btree: false,
                    ..unique(10, "t_a_key", &[1])
                },
                &["a"],
                "not a btree",
            ),
            (
                "no index at all",
                unique(10, "t_c_key", &[3]),
                &["a"],
                "no index",
            ),
            (
                "an unknown column",
                unique(10, "t_a_key", &[1]),
                &["zz"],
                "zz",
            ),
        ];
        for (case, index, declared, why) in cases {
            let declared = names(declared);
            let message = no_key(resolve_key(&table(&[]), &[index], Some(&declared)));
            assert!(message.contains(why), "{case}: {message}");
            assert!(message.contains("s.t"), "{case}: {message}");
        }
        // Another usable index of the same columns makes the declaration valid.
        let declared = names(&["a", "n"]);
        let nullable = unique(10, "t_a_n_key", &[1, 4]);
        assert!(resolve_key(&table(&[]), &[nullable], Some(&declared)).is_err());
        let declared = names(&["a"]);
        let partial = CatalogIndex {
            partial: true,
            ..unique(10, "t_a_part", &[1])
        };
        let key = resolve_key(
            &table(&[]),
            &[partial, unique(11, "t_a_key", &[1])],
            Some(&declared),
        )
        .unwrap();
        assert_eq!(key.index_oid, Some(11));
    }

    #[test]
    fn declared_key_overrides_pk_when_valid() {
        let pk = CatalogIndex {
            primary: true,
            ..unique(10, "t_pkey", &[1])
        };
        let declared = names(&["c", "b"]);
        let key = resolve_key(
            &table(&[1]),
            &[pk.clone(), unique(11, "t_c_b_key", &[3, 2])],
            Some(&declared),
        )
        .unwrap();
        assert_eq!(key.source, KeySource::Declared);
        assert_eq!(key.names(), declared);
        assert_eq!(key.index_oid, Some(11));
        // Declaring the primary key's columns is a declared key too.
        let declared = names(&["a"]);
        let key = resolve_key(&table(&[1]), &[pk], Some(&declared)).unwrap();
        assert_eq!(key.source, KeySource::Declared);
        assert_eq!(key.index_oid, Some(10));
    }

    #[test]
    fn no_key_message_names_the_fix() {
        // REPLICA IDENTITY FULL, no primary key, no replica identity index.
        let message = no_key(resolve_key(
            &table(&[]),
            &[unique(10, "t_a_key", &[1])],
            None,
        ));
        assert_eq!(
            message,
            "table s.t has no primary key or replica identity index; declare a unique key with \
             --key <columns> (a unique index over NOT NULL columns), or set one with ALTER TABLE \
             s.t REPLICA IDENTITY USING INDEX <index> (walle never alters the source)"
        );
        // A replica identity index that is not usable (here: over a nullable column) is no key.
        let identity = CatalogIndex {
            replica_identity: true,
            ..unique(10, "t_n_key", &[4])
        };
        assert!(resolve_key(&with_identity(&[], 'i'), &[identity], None).is_err());
    }

    #[test]
    fn declared_key_with_a_repeated_or_no_column_is_refused() {
        let index = unique(10, "t_a_key", &[1]);
        let message = no_key(resolve_key(
            &table(&[]),
            std::slice::from_ref(&index),
            Some(&names(&["a", "a"])),
        ));
        assert!(message.contains("twice"), "{message}");
        let message = no_key(resolve_key(&table(&[]), &[index], Some(&[])));
        assert!(message.contains("no column"), "{message}");
    }

    #[test]
    fn a_changed_key_is_detected() {
        let pk = CatalogIndex {
            primary: true,
            ..unique(10, "t_pkey", &[1])
        };
        let resolved = || resolve_key(&table(&[1]), std::slice::from_ref(&pk), None);
        let recorded = names(&["a"]);
        let other = names(&["b"]);
        let expect = |source, columns: Option<&'static [String]>| KeyRequest {
            declared: None,
            expected: Some(source),
            expected_columns: columns,
        };
        // Nothing recorded: whatever resolves.
        assert!(check_key(resolved(), &KeyRequest::default()).is_ok());
        let same = KeyRequest {
            expected_columns: Some(&recorded),
            ..expect(KeySource::PrimaryKey, None)
        };
        assert!(check_key(resolved(), &same).is_ok());
        // Columns unknown (planned before key strategies): the source alone.
        assert!(check_key(resolved(), &expect(KeySource::PrimaryKey, None)).is_ok());
        let changed = |key: &KeyRequest<'_>, result| match check_key(result, key) {
            Err(ChunkError::KeyChanged(message)) => message,
            other => panic!("expected KeyChanged, got {other:?}"),
        };
        let message = changed(&expect(KeySource::ReplicaIdentity, None), resolved());
        assert!(message.contains("replica identity"), "{message}");
        let columns = KeyRequest {
            expected_columns: Some(&other),
            ..expect(KeySource::PrimaryKey, None)
        };
        let message = changed(&columns, resolved());
        assert!(
            message.contains("(b)") && message.contains("(a)"),
            "{message}"
        );
        // The key's index was dropped: nothing resolves any more.
        let gone = resolve_key(&table(&[]), &[], None);
        let message = changed(&same, gone);
        assert!(message.contains("no primary key"), "{message}");
        // The table's changes lost their key (REPLICA IDENTITY NOTHING).
        let nothing = resolve_key(&with_identity(&[1], 'n'), std::slice::from_ref(&pk), None);
        let message = changed(&same, nothing);
        assert!(message.contains("REPLICA IDENTITY"), "{message}");
        // Other failures pass through.
        let source = Err(ChunkError::SchemaMismatch("x".into()));
        assert!(matches!(
            check_key(source, &same),
            Err(ChunkError::SchemaMismatch(_))
        ));
    }

    /// A backfill is refused whenever the table's changes carry no key (its replica identity is
    /// empty), whatever key the keyset would use: the reconciler could not tell one row's
    /// changes from another's and would evict rows it never emits.
    #[test]
    fn tables_whose_changes_carry_no_key_are_refused() {
        let pk = CatalogIndex {
            primary: true,
            ..unique(10, "t_pkey", &[1])
        };
        let code = unique(11, "t_c_key", &[3]);
        let declared = names(&["c"]);
        /// `(case, table, indexes, declared key, what the message names)`.
        type Case<'a> = (
            &'a str,
            CatalogTable,
            Vec<CatalogIndex>,
            Option<&'a [String]>,
            &'a str,
        );
        let cases: Vec<Case<'_>> = vec![
            (
                "NOTHING with a primary key",
                with_identity(&[1], 'n'),
                vec![pk.clone()],
                None,
                "REPLICA IDENTITY NOTHING",
            ),
            (
                "NOTHING with a primary key and a declared key",
                with_identity(&[1], 'n'),
                vec![pk.clone(), code.clone()],
                Some(&declared),
                "REPLICA IDENTITY NOTHING",
            ),
            (
                "NOTHING without a primary key",
                with_identity(&[], 'n'),
                vec![code.clone()],
                None,
                "REPLICA IDENTITY NOTHING",
            ),
            (
                "DEFAULT without a primary key, declared key",
                with_identity(&[], 'd'),
                vec![code.clone()],
                Some(&declared),
                "REPLICA IDENTITY DEFAULT without a primary key",
            ),
            (
                "an index identity whose index is gone",
                with_identity(&[], 'i'),
                vec![code.clone()],
                Some(&declared),
                "replica identity index",
            ),
        ];
        for (case, catalog, indexes, declared, why) in cases {
            let message = no_key(resolve_key(&catalog, &indexes, declared));
            assert!(message.contains(why), "{case}: {message}");
            assert!(message.contains("s.t"), "{case}: {message}");
            assert!(
                message.contains("ALTER TABLE s.t REPLICA IDENTITY USING INDEX")
                    && message.contains("REPLICA IDENTITY FULL")
                    && message.contains("walle never alters the source"),
                "{case}: {message}"
            );
        }
        // FULL and DEFAULT with a primary key are fine with a declared key.
        for catalog in [with_identity(&[], 'f'), with_identity(&[1], 'd')] {
            let key = resolve_key(&catalog, &[pk.clone(), code.clone()], Some(&declared)).unwrap();
            assert_eq!(key.source, KeySource::Declared);
        }
    }

    /// A publication column list that leaves out a column of the change key is refused: the
    /// primary key under DEFAULT, the index under USING INDEX, the backfill key under FULL.
    #[test]
    fn identity_columns_left_out_of_the_publication_are_refused() {
        let pk = CatalogIndex {
            primary: true,
            ..unique(10, "t_pkey", &[1, 2])
        };
        let ri = CatalogIndex {
            replica_identity: true,
            ..unique(11, "t_c_key", &[3])
        };
        let all = names(&["a", "b", "c", "n"]);
        /// `(case, table, indexes, published columns, the missing columns)`.
        type Case<'a> = (
            &'a str,
            CatalogTable,
            Vec<CatalogIndex>,
            Vec<String>,
            &'a str,
        );
        let cases: Vec<Case<'_>> = vec![
            (
                "DEFAULT, the whole primary key left out",
                with_identity(&[1, 2], 'd'),
                vec![pk.clone()],
                names(&["c", "n"]),
                "a, b",
            ),
            (
                "DEFAULT, one primary key column left out",
                with_identity(&[1, 2], 'd'),
                vec![pk.clone()],
                names(&["a", "c", "n"]),
                "b",
            ),
            (
                "USING INDEX, the index column left out",
                with_identity(&[1, 2], 'i'),
                vec![pk.clone(), ri.clone()],
                names(&["a", "b", "n"]),
                "c",
            ),
            (
                "FULL, the backfill key left out",
                with_identity(&[1, 2], 'f'),
                vec![pk.clone()],
                names(&["b", "c", "n"]),
                "a",
            ),
        ];
        for (case, catalog, indexes, published, missing) in cases {
            let key = resolve_key(&catalog, &indexes, None).expect(case);
            match check_identity_published(&catalog, &indexes, &key, &published) {
                Err(ChunkError::NoKey(message)) => {
                    assert!(message.contains("s.t"), "{case}: {message}");
                    assert!(
                        message.contains(&format!("leaves out {missing}")),
                        "{case}: {message}"
                    );
                    assert!(
                        message.contains("column list")
                            && message.contains("REPLICA IDENTITY")
                            && message.contains("walle never alters the source"),
                        "{case}: {message}"
                    );
                }
                other => panic!("{case}: expected NoKey, got {other:?}"),
            }
            // Every column published: fine.
            check_identity_published(&catalog, &indexes, &key, &all).expect(case);
        }
        // Columns outside the change key may be left out.
        let catalog = with_identity(&[1, 2], 'd');
        let key = resolve_key(&catalog, std::slice::from_ref(&pk), None).unwrap();
        check_identity_published(
            &catalog,
            std::slice::from_ref(&pk),
            &key,
            &names(&["a", "b"]),
        )
        .unwrap();
        // USING INDEX does not need the primary key published.
        let catalog = with_identity(&[1, 2], 'i');
        let indexes = [pk, ri];
        let key = resolve_key(&catalog, &indexes, None).unwrap();
        check_identity_published(&catalog, &indexes, &key, &names(&["c"])).unwrap();
    }
}
