//! The backfill chunk reader against a real Postgres: decoding equivalence with the stream,
//! snapshot consistency, keyset paging, filters, schema checks and the read-only guarantee.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use etl::data::Cell;
use etl::schema::{ColumnSchema, ReplicatedTableSchema, TableId, TableName, TableSchema, Type};
use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::emit::LogEmitter;
use walle_core::log::{LogNamespaces, Offset, WriterLease};
use walle_core::source::Source;
use walle_core::{Change, Op, Row, SourceId, Value};
use walle_log_sql::{PgLog, PgSchemaRegistry};
use walle_source_postgres::backfill_testing::{
    ChunkError, ChunkRead, ChunkRequest, connect, group_key_with, key_for, read_chunk,
};
use walle_source_postgres::{PostgresSource, PostgresSourceConfig};
use walle_testkit::pg::PgContainer;

const PARTITIONS: u32 = 4;

async fn exec(url: &str, sql: &str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn scalar(url: &str, sql: &str) -> String {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
        .fetch_one(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// A source database `src` with a system database `sys`.
async fn start_pg() -> (PgContainer, String, String) {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let (src, sys) = (pg.url("src"), pg.url("sys"));
    (pg, src, sys)
}

fn request<'a>(table: &'a str, limit: u32) -> ChunkRequest<'a> {
    ChunkRequest {
        namespace: "public",
        table,
        after: None,
        limit,
        filter: None,
        publication: "pub",
        statement_timeout: Duration::from_secs(300),
    }
}

fn lsn(text: &str) -> u64 {
    let (hi, lo) = text.split_once('/').expect("lsn");
    (u64::from_str_radix(hi, 16).unwrap() << 32) | u64::from_str_radix(lo, 16).unwrap()
}

fn values(read: &ChunkRead) -> Vec<Row> {
    read.rows
        .iter()
        .map(|cells| {
            Row(cells
                .iter()
                .map(walle_source_postgres::convert::cell_to_value)
                .collect())
        })
        .collect()
}

/// Stream every change of `src` (publication `pub`) through a real source into a `PgLog` until
/// `expected` changes arrived. Returns them with the schema the stream decoded `table` with.
async fn streamed_changes(
    src: &str,
    sys: &str,
    writes: &str,
    expected: usize,
    table: &str,
) -> (Vec<Change>, ReplicatedTableSchema) {
    let root = PgLog::connect(sys, PARTITIONS).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    let emitter = Arc::new(LogEmitter::new(
        log.clone(),
        WriterLease {
            writer: "reader:src".into(),
            epoch: 1,
        },
    ));
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(root.read_pool().clone())
            .await
            .expect("schema registry"),
    );
    let source = Arc::new(PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.to_owned(),
            publication: "pub".into(),
            system_db_url: sys.to_owned(),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            max_in_flight: PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
            memory_backpressure: None,
        },
        schemas,
    ));
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        let source = source.clone();
        async move { source.run(emitter, shutdown).await }
    });

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let active: i64 = scalar(
            src,
            "select count(*)::text from pg_replication_slots where database = 'src' and active",
        )
        .await
        .parse()
        .unwrap();
        if active > 0 {
            break;
        }
        assert!(!run.is_finished(), "source exited early");
        assert!(Instant::now() < deadline, "no active replication slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    exec(src, writes).await;

    let deadline = Instant::now() + Duration::from_secs(20);
    let changes = loop {
        let mut changes = Vec::new();
        for partition in 0..PARTITIONS {
            let entries = log
                .read(partition, Offset(0), 1_000)
                .await
                .expect("read log");
            changes.extend(entries.into_iter().map(|e| e.change));
        }
        if changes.len() >= expected {
            break changes;
        }
        assert!(
            Instant::now() < deadline,
            "only {} of {expected} changes: {changes:?}",
            changes.len()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let schema = stream_schema_of(&source, table);
    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(20), run).await;
    (changes, schema)
}

fn stream_schema_of(source: &PostgresSource, table: &str) -> ReplicatedTableSchema {
    walle_source_postgres::backfill_testing::stream_schema(source, "public", table)
        .expect("the stream decoded the table")
}

/// A chunk row keys like the streamed change of that row: the same key and the same group key.
fn assert_keyed_like_stream(schema: &ReplicatedTableSchema, cells: &[Cell], streamed: &Change) {
    let key = key_for(schema, cells);
    assert_eq!(key, streamed.key, "key of {streamed:?}");
    let mut probe = streamed.clone();
    assert_eq!(
        group_key_with(&mut probe, key),
        streamed.group_key(),
        "group key of {streamed:?}"
    );
}

const EDGE_TABLE: &str = "create table edge(id int primary key, n numeric, tstz timestamptz, \
    ts timestamp, d date, t time, ttz timetz, b bytea, ia int[], j jsonb, u uuid, iv interval, \
    s text, ta text[], f8 float8, f4 real, bo boolean, bi bigint, sm smallint, ti text); \
    create publication pub for table edge;";

const EDGE_ROWS: &str = r#"insert into edge values
  (1, 'NaN', 'infinity', '-infinity', 'infinity', '00:00:00', '12:00:00-05',
   '\x00ff', '{1,NULL,3}', '{"a": [1, null], "b": "x"}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
   '1 year 2 mons 3 days 04:05:06.789', E'it''s a \\ back"slash', E'{"a,b","c\\"d",NULL,"NULL",\\\\}',
   1.5, -0.0, true, 9223372036854775807, -32768, 'plain'),
  (2, 'Infinity', '-infinity', 'infinity', '-infinity', '24:00:00', '00:30:00+05:30',
   '\x', '{}', 'null', '00000000-0000-0000-0000-000000000000',
   '-1 days', '', '{}', 'Infinity', '-Infinity', false, -9223372036854775808, 32767, ''),
  (3, '-Infinity', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
   NULL, NULL, NULL, NULL, NULL, NULL),
  (4, '12345678901234567890.123456789', '2024-01-02 03:04:05.123456+00',
   '2024-01-02 03:04:05.123456', '2024-01-02', '23:59:59.999999', '03:04:05.5-03:30',
   '\xdeadbeef', '{-2147483648,2147483647}', '[1.5, "s", true]', 'ffffffff-ffff-ffff-ffff-ffffffffffff',
   '00:00:00', E'line\nbreak é中', '{"x y"}', 3.141592653589793, 1.1, true, 0, 0, 'NULL'),
  (5, '-0.000000001', '0001-01-01 00:00:00+00 BC', '4713-01-01 00:00:00 BC', '9999-12-31',
   '00:00:00.000001', '23:59:59.999999+14:59', '\x5c', '{NULL}', '"str"', NULL,
   '178000000 years', '{', '{NULL,NULL}', 1e300, 1e-30, NULL, NULL, NULL, '');"#;

#[tokio::test]
#[ignore = "needs Docker"]
async fn backfill_decoding_equals_stream_decoding() {
    let (_pg, src, sys) = start_pg().await;
    exec(&src, EDGE_TABLE).await;

    let (changes, stream) = streamed_changes(&src, &sys, EDGE_ROWS, 5, "edge").await;
    let streamed: HashMap<i64, &Change> = changes
        .iter()
        .filter(|c| c.op == Op::Insert)
        .map(|c| match c.key.0[0] {
            Value::Int(id) => (id, c),
            ref other => panic!("key {other:?}"),
        })
        .collect();
    assert_eq!(streamed.len(), 5);

    let mut conn = connect(&src).await.expect("connect source");
    // Once with the schema the stream decoded with, once with the catalog-derived fallback.
    for stream in [Some(stream), None] {
        let with_stream = stream.is_some();
        let read = read_chunk(&mut conn, request("edge", 100), stream, None)
            .await
            .expect("chunk");
        assert!(read.last);
        assert_eq!(read.rows.len(), 5);
        // Guard against a vacuous comparison: the edge values are really there.
        let rows = values(&read);
        assert_eq!(rows[0].0[1], Value::Decimal("NaN".into()));
        assert_eq!(rows[0].0[2], Value::TimestampTz(i64::MAX));
        assert_eq!(rows[1].0[3], Value::Timestamp(i64::MAX));
        assert_eq!(rows[0].0[12], Value::Text("it's a \\ back\"slash".into()));
        assert_eq!(rows[2].0[1], Value::Decimal("-Infinity".into()));
        assert!(rows[2].0[2..].iter().all(|v| *v == Value::Null));
        for (cells, row) in read.rows.iter().zip(rows) {
            let Value::Int(id) = row.0[0] else {
                panic!("id {row:?}")
            };
            let change = streamed[&id];
            assert_eq!(
                Some(&row),
                change.after.as_ref(),
                "row {id} (stream schema: {with_stream})"
            );
            assert_keyed_like_stream(&read.schema, cells, change);
        }
    }
}

/// Chunk rows key like streamed changes for every replica identity, with the stream's schema and
/// with the catalog-derived fallback.
async fn assert_identity_keys(ddl: &str, writes: &str, expected: usize) {
    let (_pg, src, sys) = start_pg().await;
    exec(&src, ddl).await;
    let (changes, stream) = streamed_changes(&src, &sys, writes, expected, "t").await;
    let inserts: Vec<&Change> = changes.iter().filter(|c| c.op == Op::Insert).collect();
    assert_eq!(inserts.len(), expected);
    let mut conn = connect(&src).await.expect("connect source");
    for stream in [Some(stream), None] {
        let read = read_chunk(&mut conn, request("t", 100), stream, None)
            .await
            .expect("chunk");
        assert_eq!(read.rows.len(), expected);
        for (cells, row) in read.rows.iter().zip(values(&read)) {
            let change = inserts
                .iter()
                .find(|c| c.after.as_ref() == Some(&row))
                .unwrap_or_else(|| panic!("no streamed change for {row:?}"));
            assert_keyed_like_stream(&read.schema, cells, change);
        }
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keys_match_the_stream_for_default_identity() {
    assert_identity_keys(
        "create table t(id int primary key, email text not null, v text); \
         create publication pub for table t;",
        "insert into t values (1, 'a@x', 'v1'), (2, 'b@x', 'v2');",
        2,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keys_match_the_stream_for_identity_using_a_foreign_index() {
    // The identity index does not contain the primary key.
    assert_identity_keys(
        "create table t(id int primary key, email text not null, v text); \
         create unique index t_email on t(email); \
         alter table t replica identity using index t_email; \
         create publication pub for table t;",
        "insert into t values (1, 'a@x', 'v1'), (2, 'b@x', 'v2');",
        2,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keys_match_the_stream_for_full_identity() {
    assert_identity_keys(
        "create table t(id int primary key, email text not null, v text); \
         alter table t replica identity full; create publication pub for table t;",
        "insert into t values (1, 'a@x', 'v1'), (2, 'b@x', 'v2');",
        2,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keys_match_the_stream_for_identity_nothing() {
    assert_identity_keys(
        "create table t(id int primary key, email text not null, v text); \
         alter table t replica identity nothing; \
         create publication pub for table t with (publish = 'insert');",
        "insert into t values (1, 'a@x', 'v1'), (2, 'b@x', 'v2');",
        2,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn snapshot_and_rows_are_consistent() {
    let (_pg, src, _sys) = start_pg().await;
    exec(
        &src,
        "create table t(id int primary key, v text); create publication pub for table t; \
         insert into t values (1, 'a'), (2, 'b');",
    )
    .await;

    // A second connection holds an open transaction that inserted id 50.
    let mut open = PgConnection::connect(&src).await.expect("connect");
    sqlx::raw_sql("begin; insert into t values (50, 'open');")
        .execute(&mut open)
        .await
        .expect("open tx");
    let open_xid: u64 = sqlx::query_scalar::<_, String>("select pg_current_xact_id()::text")
        .fetch_one(&mut open)
        .await
        .expect("xid")
        .parse()
        .unwrap();

    // A commit made just before the chunk.
    exec(&src, "insert into t values (3, 'c')").await;
    let before = lsn(&scalar(&src, "select pg_current_wal_insert_lsn()::text").await);

    let mut conn = connect(&src).await.expect("connect source");
    let read = read_chunk(&mut conn, request("t", 100), None, None)
        .await
        .expect("chunk");
    assert!(
        read.snapshot.xip.contains(&open_xid),
        "{:?} does not list {open_xid}",
        read.snapshot
    );
    assert!(!read.snapshot.visible(open_xid));
    assert!(read.insert_lsn >= before, "{} < {before}", read.insert_lsn);
    let ids: Vec<Value> = values(&read).into_iter().map(|r| r.0[0].clone()).collect();
    assert_eq!(ids, vec![Value::Int(1), Value::Int(2), Value::Int(3)]);

    sqlx::raw_sql("commit")
        .execute(&mut open)
        .await
        .expect("commit");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keyset_covers_every_row_once_for_awkward_keys() {
    let (_pg, src, _sys) = start_pg().await;
    exec(
        &src,
        r#"create table k_comp(a text, b int, n int not null, primary key (a, b));
           create table k_num(k numeric(12,3) primary key, n int not null);
           create table k_uuid(k uuid primary key, n int not null);
           create table k_tstz(k timestamptz primary key, n int not null);
           create publication pub for table k_comp, k_num, k_uuid, k_tstz;
           insert into k_comp select
               (array['', 'a', 'A', 'it''s', 'back\slash', 'q"uote', E'new\nline', 'é', 'z'])[1 + i % 9],
               i / 9, i from generate_series(0, 99) i;
           insert into k_num select (i - 50) * 0.125, i from generate_series(0, 99) i;
           insert into k_uuid select md5(i::text)::uuid, i from generate_series(0, 99) i;
           insert into k_tstz select timestamptz '2024-01-01 00:00:00+00' + i * interval '1 hour 1 microsecond', i
               from generate_series(0, 99) i;"#,
    )
    .await;

    let mut conn = connect(&src).await.expect("connect source");
    for table in ["k_comp", "k_num", "k_uuid", "k_tstz"] {
        for limit in [7u32, 10] {
            let mut seen: Vec<i64> = Vec::new();
            let mut after: Option<Vec<Option<String>>> = None;
            let mut chunks = 0;
            loop {
                let read = read_chunk(
                    &mut conn,
                    ChunkRequest {
                        after: after.as_deref(),
                        ..request(table, limit)
                    },
                    None,
                    None,
                )
                .await
                .unwrap_or_else(|e| panic!("{table}: {e:?}"));
                chunks += 1;
                assert_eq!(read.rows.len(), read.keys_text.len());
                let n_index = read
                    .schema
                    .column_schemas()
                    .position(|c| c.name == "n")
                    .unwrap();
                for cells in &read.rows {
                    let Cell::I32(n) = cells[n_index] else {
                        panic!("n: {cells:?}")
                    };
                    seen.push(i64::from(n));
                }
                if read.last {
                    assert!(read.rows.len() < limit as usize);
                    break;
                }
                assert_eq!(read.rows.len(), limit as usize);
                after = read.keys_text.last().cloned();
                assert!(chunks < 100, "{table}: no progress");
            }
            let unique: BTreeSet<i64> = seen.iter().copied().collect();
            assert_eq!(seen.len(), 100, "{table} limit {limit}: {seen:?}");
            assert_eq!(unique.len(), 100, "{table} limit {limit}: duplicates");
        }
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn filter_and_publication_row_filter_and_column_list_apply() {
    let (_pg, src, _sys) = start_pg().await;
    exec(
        &src,
        "create table t(id int primary key, a text, b text, c text); \
         create publication pub for table t (id, a, b) where (id % 2 = 0); \
         insert into t select i, 'a' || i, 'b' || i, 'c' || i from generate_series(1, 20) i;",
    )
    .await;
    let mut conn = connect(&src).await.expect("connect source");

    let read = read_chunk(
        &mut conn,
        ChunkRequest {
            filter: Some("id > 4"),
            ..request("t", 100)
        },
        None,
        None,
    )
    .await
    .expect("chunk");
    let names: Vec<&str> = read
        .schema
        .column_schemas()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(names, ["id", "a", "b"]);
    let ids: Vec<i64> = values(&read)
        .iter()
        .map(|r| match r.0[0] {
            Value::Int(i) => i,
            _ => panic!(),
        })
        .collect();
    assert_eq!(ids, [6, 8, 10, 12, 14, 16, 18, 20]);
    assert!(
        values(&read)
            .iter()
            .all(|r| r.0.len() == 3 && r.0[1] == Value::Text(format!("a{}", r.0[0].as_int())))
    );

    // The user's filter is parenthesized: an `or` must not escape the row filter.
    let read = read_chunk(
        &mut conn,
        ChunkRequest {
            filter: Some("id = 1 or id = 8"),
            ..request("t", 100)
        },
        None,
        None,
    )
    .await
    .expect("chunk");
    assert_eq!(
        values(&read)
            .iter()
            .map(|r| r.0[0].as_int())
            .collect::<Vec<_>>(),
        [8]
    );
}

trait AsInt {
    fn as_int(&self) -> i64;
}

impl AsInt for Value {
    fn as_int(&self) -> i64 {
        match self {
            Value::Int(i) => *i,
            other => panic!("{other:?}"),
        }
    }
}

/// A stream schema built by hand: `columns` of table `oid`, all replicated.
fn stream_schema(oid: u32, columns: &[(&str, Type, i32)]) -> ReplicatedTableSchema {
    let columns = columns
        .iter()
        .zip(1..)
        .map(|((name, typ, modifier), n)| {
            let mut c = ColumnSchema::new((*name).to_owned(), typ.clone(), *modifier, n, n > 1);
            if n == 1 {
                c = c.with_primary_key_ordinal_position(Some(1));
            }
            c
        })
        .collect();
    ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(oid),
        TableName::new("public".into(), "t".into()),
        columns,
    )))
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn schema_mismatch_when_stream_schema_differs() {
    let (_pg, src, _sys) = start_pg().await;
    exec(
        &src,
        "create table t(id int primary key, a text, b text); \
         create publication pub for table t; insert into t values (1, 'a', 'b');",
    )
    .await;
    let oid: u32 = scalar(&src, "select 't'::regclass::oid::int8::text")
        .await
        .parse()
        .unwrap();
    let mut conn = connect(&src).await.expect("connect source");

    // The stream schema lacks column `b`.
    let missing = stream_schema(oid, &[("id", Type::INT4, -1), ("a", Type::TEXT, -1)]);
    let err = read_chunk(&mut conn, request("t", 10), Some(missing), None)
        .await
        .expect_err("mismatch");
    assert!(matches!(err, ChunkError::SchemaMismatch(_)), "{err:?}");

    // A wrong type modifier is a difference too.
    let typmod = stream_schema(
        oid,
        &[
            ("id", Type::INT4, -1),
            ("a", Type::TEXT, 14),
            ("b", Type::TEXT, -1),
        ],
    );
    let err = read_chunk(&mut conn, request("t", 10), Some(typmod), None)
        .await
        .expect_err("mismatch");
    assert!(matches!(err, ChunkError::SchemaMismatch(_)), "{err:?}");

    // The same schema as the catalog reads fine, and so does the connection afterwards.
    let exact = stream_schema(
        oid,
        &[
            ("id", Type::INT4, -1),
            ("a", Type::TEXT, -1),
            ("b", Type::TEXT, -1),
        ],
    );
    let read = read_chunk(&mut conn, request("t", 10), Some(exact), None)
        .await
        .expect("matching schema");
    assert_eq!(
        values(&read),
        vec![Row(vec![
            Value::Int(1),
            Value::Text("a".into()),
            Value::Text("b".into())
        ])]
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn not_published_and_no_primary_key_are_reported() {
    let (_pg, src, _sys) = start_pg().await;
    exec(
        &src,
        "create table in_pub(id int primary key); create table other(id int primary key); \
         create table nopk(a int); alter table nopk replica identity full; \
         create publication pub for table in_pub, nopk;",
    )
    .await;
    let mut conn = connect(&src).await.expect("connect source");
    let err = read_chunk(&mut conn, request("other", 10), None, None)
        .await
        .expect_err("not published");
    assert!(matches!(err, ChunkError::NotPublished), "{err:?}");
    let err = read_chunk(&mut conn, request("missing", 10), None, None)
        .await
        .expect_err("not published");
    assert!(matches!(err, ChunkError::NotPublished), "{err:?}");
    let err = read_chunk(&mut conn, request("nopk", 10), None, None)
        .await
        .expect_err("no pk");
    assert!(matches!(err, ChunkError::NoPrimaryKey), "{err:?}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn chunk_transaction_is_read_only() {
    let (_pg, src, _sys) = start_pg().await;
    exec(
        &src,
        "create table t(id int primary key); create publication pub for table t; \
         insert into t values (1); create sequence s;",
    )
    .await;
    let mut conn = connect(&src).await.expect("connect source");
    let err = read_chunk(
        &mut conn,
        ChunkRequest {
            filter: Some("(select nextval('s')) > 0"),
            ..request("t", 10)
        },
        None,
        None,
    )
    .await
    .expect_err("read only");
    match &err {
        ChunkError::Filter(message) => {
            assert!(message.contains("read-only transaction"), "{message}")
        }
        other => panic!("{other:?}"),
    }
    let state = scalar(&src, "select last_value::text || is_called::text from s").await;
    assert_eq!(state, "1false", "the sequence moved");

    // The failed transaction was rolled back: the connection works.
    let read = read_chunk(&mut conn, request("t", 10), None, None)
        .await
        .expect("chunk after failure");
    assert_eq!(read.rows.len(), 1);

    // A malformed filter is a filter error too.
    let err = read_chunk(
        &mut conn,
        ChunkRequest {
            filter: Some("no_such_column = 1"),
            ..request("t", 10)
        },
        None,
        None,
    )
    .await
    .expect_err("bad filter");
    assert!(matches!(err, ChunkError::Filter(_)), "{err:?}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn filters_cannot_leave_the_transaction_or_their_parentheses() {
    let (_pg, src, _sys) = start_pg().await;
    exec(
        &src,
        "create table t(id int primary key, v int); create publication pub for table t \
         where (id % 2 = 0); insert into t select i, i from generate_series(1, 10) i;",
    )
    .await;
    let mut conn = connect(&src).await.expect("connect source");
    for filter in [
        "true); select 1; select (1",
        "true) limit 1; commit; delete from t; select (1",
        "a) or (b",
        "id > 0) or (true",
        "true -- )",
        "$é$'$é$ <> 'a') or true or ($é$'$é$ <> 'b'",
    ] {
        let err = read_chunk(
            &mut conn,
            ChunkRequest {
                filter: Some(filter),
                ..request("t", 100)
            },
            None,
            None,
        )
        .await
        .expect_err(filter);
        assert!(matches!(err, ChunkError::Filter(_)), "{filter}: {err:?}");
    }
    assert_eq!(scalar(&src, "select count(*)::text from t").await, "10");
    // A plain chunk afterwards still sees only the publication's rows.
    let read = read_chunk(&mut conn, request("t", 100), None, None)
        .await
        .expect("chunk");
    assert_eq!(read.rows.len(), 5);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn dropped_chunk_does_not_leave_a_stale_snapshot() {
    let (_pg, src, _sys) = start_pg().await;
    exec(
        &src,
        "create table t(id int primary key); create publication pub for table t; \
         insert into t values (1);",
    )
    .await;
    let mut conn = connect(&src).await.expect("connect source");
    // Cancel a chunk after its snapshot was taken, while its filter sleeps.
    let cancelled = tokio::time::timeout(
        Duration::from_millis(500),
        read_chunk(
            &mut conn,
            ChunkRequest {
                filter: Some("(select pg_sleep(2)) is not null"),
                ..request("t", 10)
            },
            None,
            None,
        ),
    )
    .await;
    assert!(cancelled.is_err(), "the chunk finished before the timeout");

    // A transaction committed after the drop: the next chunk's snapshot must see it.
    exec(&src, "insert into t values (2)").await;
    let after: u64 = scalar(&src, "select (pg_current_snapshot() ::text)")
        .await
        .split(':')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let read = read_chunk(&mut conn, request("t", 10), None, None)
        .await
        .expect("chunk after cancellation");
    assert!(
        read.snapshot.xmax >= after,
        "stale snapshot {:?}, xmax now {after}",
        read.snapshot
    );
    assert_eq!(read.rows.len(), 2);
}

/// The chunk transaction runs with the backfill's own `statement_timeout`, not the connection's
/// 30 s from etl's connection options: zero is no limit, and a query over the limit fails with
/// the server's timeout (SQLSTATE 57014) as a source error, which the manager retries.
#[tokio::test]
#[ignore = "needs Docker"]
async fn chunk_uses_the_backfill_statement_timeout() {
    let (_pg, src, _sys) = start_pg().await;
    exec(
        &src,
        "create table t(id int primary key); create publication pub for table t; \
         insert into t values (1);",
    )
    .await;
    let mut conn = connect(&src).await.expect("connect source");
    for (timeout, shown) in [
        (Duration::ZERO, "0"),
        (Duration::from_secs(300), "5min"),
        (Duration::from_millis(1500), "1500ms"),
    ] {
        let filter = format!("current_setting('statement_timeout') = '{shown}'");
        let read = read_chunk(
            &mut conn,
            ChunkRequest {
                filter: Some(&filter),
                statement_timeout: timeout,
                ..request("t", 10)
            },
            None,
            None,
        )
        .await
        .unwrap_or_else(|e| panic!("{timeout:?}: {e:?}"));
        assert_eq!(
            read.rows.len(),
            1,
            "statement_timeout is {shown} for {timeout:?}"
        );
    }

    let err = read_chunk(
        &mut conn,
        ChunkRequest {
            filter: Some("(select pg_sleep(1)) is not null"),
            statement_timeout: Duration::from_millis(100),
            ..request("t", 10)
        },
        None,
        None,
    )
    .await
    .expect_err("over the statement timeout");
    match &err {
        ChunkError::Source(sqlx::Error::Database(db)) => {
            assert_eq!(db.code().as_deref(), Some("57014"), "{err:?}");
        }
        other => panic!("{other:?}"),
    }
    // The timeout is the transaction's own: the session keeps etl's.
    let session = scalar_on(&mut conn, "select current_setting('statement_timeout')").await;
    assert_eq!(session, "30s");
}

async fn scalar_on(conn: &mut PgConnection, sql: &str) -> String {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
        .fetch_one(conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}
