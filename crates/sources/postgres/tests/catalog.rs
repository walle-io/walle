//! `catalog::published_tables` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-source-postgres --test catalog -- --ignored`.

use sqlx::{Connection, PgConnection};
use walle_source_postgres::catalog::{PublishedTable, published_tables};
use walle_testkit::pg::PgContainer;

async fn exec(url: &str, sql: &'static str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sql)
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// A column as `(name, type_name, nullable, key_ordinal)`.
type Col<'a> = (&'a str, &'a str, bool, Option<u16>);

fn summary(t: &PublishedTable) -> (String, Vec<Col<'_>>, bool) {
    (
        format!("{}.{}", t.namespace, t.table),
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
            .collect(),
        t.full_identity,
    )
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn reads_columns_keys_and_identity_read_only() {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    let url = pg.url("src");
    exec(
        &url,
        "create schema sales;
         create type mood as enum ('ok');
         create table public.orders(
             id int8 primary key, total numeric not null, note text, tags int4[], m mood,
             dropped int4);
         alter table public.orders drop column dropped;
         create table sales.events(b text not null, a int4 not null, primary key (a, b));
         alter table sales.events replica identity full;
         create table public.listed(id int4 primary key, secret text, shown text);
         create table public.unpublished(id int4 primary key);
         create publication pub for table public.orders, sales.events,
             public.listed (id, shown);",
    )
    .await;

    let tables = published_tables(&url, "pub").await.expect("read");
    let got: Vec<_> = tables.iter().map(summary).collect();
    assert_eq!(
        got,
        [
            (
                "public.listed".to_owned(),
                vec![
                    ("id", "int4", false, Some(1)),
                    ("shown", "text", true, None)
                ],
                false
            ),
            (
                "public.orders".to_owned(),
                vec![
                    ("id", "int8", false, Some(1)),
                    ("total", "numeric", false, None),
                    ("note", "text", true, None),
                    ("tags", "_int4", true, None),
                    // A user-defined type is decoded as text, as etl decodes it.
                    ("m", "text", true, None),
                ],
                false
            ),
            (
                "sales.events".to_owned(),
                vec![("b", "text", false, Some(2)), ("a", "int4", false, Some(1)),],
                true
            ),
        ]
    );

    let err = published_tables(&url, "nope").await.unwrap_err();
    assert_eq!(err, "publication nope does not exist");
    let bad = url.replacen("postgres:postgres@", "postgres:wrong@", 1);
    let err = published_tables(&bad, "pub").await.unwrap_err();
    assert!(err.starts_with("cannot connect: "), "{err}");
    assert!(!err.contains("wrong"), "{err}");
}
