//! A read-only catalog read of a publication's table schemas, for `walle types generate` (plan
//! 16c): the columns the stream would register for each table, and its replica identity.
//!
//! The connection is the enrichment one's (16b): etl's connection settings from the source URL,
//! with `default_transaction_read_only` on and no statement logging; the read itself runs in a
//! `READ ONLY` transaction.

use std::time::Duration;

use etl::config::{IntoConnectOptions, PgConnectionOptions};
use etl_postgres::publications::publication_table_ids_query;
use etl_postgres::type_utils::convert_type_oid_to_type;
use sqlx::postgres::PgConnectOptions;
use sqlx::{ConnectOptions, Connection, PgConnection};
use walle_core::schema::Column;

use crate::seed::{CatalogTable, read_catalog_table};

/// Upper bound for connecting.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Upper bound for the whole read, once connected.
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// One published table as the catalog describes it now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedTable {
    pub namespace: String,
    pub table: String,
    /// The published columns in `attnum` order, typed and keyed as the stream registers them
    /// (`type_name` from etl's type mapping, `key_ordinal` by the change key's rule).
    pub columns: Vec<Column>,
    /// `REPLICA IDENTITY FULL`.
    pub full_identity: bool,
}

/// Every table of `publication`, sorted by namespace and table, read in one read-only
/// transaction. An error is its text (cannot connect, publication missing, query failed); the
/// URL is not part of it.
pub async fn published_tables(
    connection_url: &str,
    publication: &str,
) -> Result<Vec<PublishedTable>, String> {
    let config = crate::source::pg_connection(connection_url).map_err(|e| e.to_string())?;
    let options = PgConnectionOptions::builder("walle_types").build();
    let connect: PgConnectOptions = config.with_db(Some(&options));
    let connect = connect
        .options([("default_transaction_read_only", "on")])
        .disable_statement_logging();
    let mut conn = match tokio::time::timeout(CONNECT_TIMEOUT, connect.connect()).await {
        Ok(Ok(conn)) => conn,
        Ok(Err(e)) => return Err(format!("cannot connect: {e}")),
        Err(_) => return Err(format!("no connection within {CONNECT_TIMEOUT:?}")),
    };
    let read = tokio::time::timeout(READ_TIMEOUT, read(&mut conn, publication)).await;
    let _ = conn.close().await;
    match read {
        Ok(Ok(tables)) => Ok(tables),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err(format!("no answer within {READ_TIMEOUT:?}")),
    }
}

async fn read(conn: &mut PgConnection, publication: &str) -> Result<Vec<PublishedTable>, String> {
    let mut tx = conn.begin().await.map_err(|e| e.to_string())?;
    sqlx::query("set transaction read only")
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
    let exists: bool = sqlx::query_scalar(
        "select exists (select 1 from pg_catalog.pg_publication where pubname = $1)",
    )
    .bind(publication)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| e.to_string())?;
    if !exists {
        return Err(format!("publication {publication} does not exist"));
    }
    // etl's own query, which quotes `publication` as a literal.
    let oids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select t.oid::int8 from ({}) t",
        publication_table_ids_query(publication)
    )))
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| e.to_string())?;
    let mut tables = Vec::with_capacity(oids.len());
    for oid in oids {
        let table = read_catalog_table(&mut tx, oid)
            .await
            .map_err(|e| e.to_string())?;
        // `attnames`: the publication's column list, or every column (PG 15+).
        let published: Option<Vec<String>> = sqlx::query_scalar(
            "select p.attnames::text[] from pg_catalog.pg_publication_tables p
             where p.pubname::text = $1 and p.schemaname::text = $2 and p.tablename::text = $3",
        )
        .bind(publication)
        .bind(&table.schema_name)
        .bind(&table.table_name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| e.to_string())?
        .flatten();
        // The replica identity index's columns, for `REPLICA IDENTITY USING INDEX`.
        let index: Vec<i32> = sqlx::query_scalar(
            "select coalesce(
                 (select array_agg(k.attnum::int4 order by k.n)
                  from pg_catalog.pg_index i
                  cross join lateral unnest(i.indkey) with ordinality as k(attnum, n)
                  where i.indrelid = $1::int8::oid and i.indisreplident),
                 '{}'::int4[])",
        )
        .bind(oid)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        tables.push(published_table(table, published.as_deref(), &index));
    }
    tx.commit().await.map_err(|e| e.to_string())?;
    tables.sort_by(|a, b| (&a.namespace, &a.table).cmp(&(&b.namespace, &b.table)));
    Ok(tables)
}

/// `table`'s published columns (`published` names them; `None` is every column) with key
/// ordinals by the rule of `convert::KeyPlan`: the primary key when every key column is published
/// and in the replica identity (or the identity is full), else the identity's columns in column
/// order. `index` holds the replica identity index's `attnum`s.
fn published_table(
    table: CatalogTable,
    published: Option<&[String]>,
    index: &[i32],
) -> PublishedTable {
    let mut columns = table.columns;
    columns.sort_by_key(|c| c.attnum);
    columns.retain(|c| published.is_none_or(|p| p.contains(&c.attname)));
    let full = table.replica_identity == 'f';
    let identity: Vec<i32> = match table.replica_identity {
        'd' => table.primary_key_attnums.clone(),
        'f' => columns.iter().map(|c| c.attnum).collect(),
        'i' => index.to_vec(),
        _ => Vec::new(),
    };
    let identity: Vec<i32> = identity
        .into_iter()
        .filter(|a| columns.iter().any(|c| c.attnum == *a))
        .collect();
    let pk = &table.primary_key_attnums;
    let use_pk = !pk.is_empty()
        && pk.iter().all(|a| columns.iter().any(|c| c.attnum == *a))
        && (full || pk.iter().all(|a| identity.contains(a)));
    let key: Vec<i32> = match use_pk {
        true => pk.clone(),
        false => columns
            .iter()
            .map(|c| c.attnum)
            .filter(|a| identity.contains(a))
            .collect(),
    };
    PublishedTable {
        namespace: table.schema_name,
        table: table.table_name,
        columns: columns
            .into_iter()
            .map(|c| Column {
                type_name: convert_type_oid_to_type(c.atttypid).name().to_owned(),
                nullable: !c.attnotnull,
                key_ordinal: key
                    .iter()
                    .position(|&a| a == c.attnum)
                    .and_then(|i| u16::try_from(i + 1).ok()),
                source: serde_json::json!({
                    "attnum": c.attnum,
                    "type_oid": c.atttypid,
                    "typmod": c.atttypmod,
                }),
                name: c.attname,
            })
            .collect(),
        full_identity: full,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::seed::CatalogColumn;

    fn column(name: &str, attnum: i32, typ: u32, notnull: bool) -> CatalogColumn {
        CatalogColumn {
            attname: name.into(),
            attnum,
            atttypid: typ,
            atttypmod: -1,
            formatted_type: String::new(),
            base_type_oid: typ,
            base_typmod: -1,
            base_formatted_type: String::new(),
            attnotnull: notnull,
            default_expression: None,
        }
    }

    /// `public.t(a int4 not null, b text, c int8 not null)` in attnum order 1, 2, 3, given out of
    /// order.
    fn table(pk: Vec<i32>, replica_identity: char) -> CatalogTable {
        CatalogTable {
            oid: 42,
            schema_name: "public".into(),
            table_name: "t".into(),
            columns: vec![
                column("c", 3, 20, true),
                column("a", 1, 23, true),
                column("b", 2, 25, false),
            ],
            primary_key_attnums: pk,
            primary_key_deferrable: false,
            replica_identity,
        }
    }

    fn summary(t: &PublishedTable) -> Vec<(&str, &str, bool, Option<u16>)> {
        t.columns
            .iter()
            .map(|c| {
                (
                    c.name.as_str(),
                    c.type_name.as_str(),
                    c.nullable,
                    c.key_ordinal,
                )
            })
            .collect()
    }

    #[test]
    fn primary_key_in_key_order() {
        let t = published_table(table(vec![3, 1], 'd'), None, &[]);
        assert!(!t.full_identity);
        assert_eq!(
            summary(&t),
            [
                ("a", "int4", false, Some(2)),
                ("b", "text", true, None),
                ("c", "int8", false, Some(1)),
            ]
        );
    }

    #[test]
    fn full_identity_keeps_the_primary_key() {
        let t = published_table(table(vec![1], 'f'), None, &[]);
        assert!(t.full_identity);
        assert_eq!(summary(&t)[0].3, Some(1));
        assert_eq!(summary(&t)[1].3, None);
    }

    #[test]
    fn full_identity_without_primary_key_keys_every_column() {
        let t = published_table(table(vec![], 'f'), None, &[]);
        let keys: Vec<_> = summary(&t).iter().map(|c| c.3).collect();
        assert_eq!(keys, [Some(1), Some(2), Some(3)]);
    }

    #[test]
    fn identity_index_not_covering_the_primary_key_is_the_key() {
        let t = published_table(table(vec![1], 'i'), None, &[3]);
        let keys: Vec<_> = summary(&t).iter().map(|c| c.3).collect();
        assert_eq!(keys, [None, None, Some(1)]);
    }

    #[test]
    fn column_list_drops_unpublished_columns_and_an_unpublished_key() {
        let published = ["a".to_owned(), "b".to_owned()];
        let t = published_table(table(vec![3], 'd'), Some(&published), &[]);
        assert_eq!(
            summary(&t),
            [("a", "int4", false, None), ("b", "text", true, None)]
        );
    }

    #[test]
    fn unknown_type_oids_are_text_as_etl_decodes_them() {
        let mut t = table(vec![1], 'd');
        t.columns[0].atttypid = 99_999;
        let t = published_table(t, None, &[]);
        assert_eq!(summary(&t)[2].1, "text");
    }
}
