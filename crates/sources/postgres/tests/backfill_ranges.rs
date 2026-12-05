//! Range planning against a real Postgres: the planned ranges, read to their ends with the chunk
//! reader, cover every row exactly once, whatever the statistics say.

use std::collections::HashMap;
use std::time::Duration;

use sqlx::{Connection, PgConnection};
use walle_source_postgres::backfill_testing::{
    ChunkRequest, ChunkScope, KeyRequest, RangeSpec, connect, plan_table_ranges, read_chunk,
};
use walle_testkit::pg::PgContainer;

const CHUNK_SIZE: u32 = 997;

async fn exec(url: &str, sql: &str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn start_pg() -> (PgContainer, String) {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    let src = pg.url("src");
    (pg, src)
}

/// Every range of `ranges` read to its end in keyset chunks of [`CHUNK_SIZE`]: the key texts of
/// every row read, with how many times each was read.
async fn read_ranges(url: &str, table: &str, ranges: &[RangeSpec]) -> HashMap<Vec<String>, u32> {
    let mut conn = connect(url).await.expect("connect source");
    let mut seen: HashMap<Vec<String>, u32> = HashMap::new();
    for spec in ranges {
        let mut after: Option<Vec<Option<String>>> = None;
        loop {
            let read = read_chunk(
                &mut conn,
                ChunkRequest {
                    namespace: "public",
                    table,
                    scope: ChunkScope::After(after.as_deref()),
                    limit: CHUNK_SIZE,
                    filter: None,
                    publication: "pub",
                    statement_timeout: Duration::from_secs(300),
                    key: KeyRequest::default(),
                    max_bytes: None,
                    range: Some(spec),
                },
                None,
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("range {spec:?}: {e}"));
            for key in &read.keys_text {
                let key: Vec<String> = key.iter().map(|k| k.clone().expect("not null")).collect();
                *seen.entry(key).or_default() += 1;
            }
            if let Some(last) = read.keys_text.last() {
                after = Some(last.clone());
            }
            if read.last {
                break;
            }
        }
    }
    seen
}

/// Reads `table` in the ranges planned with `parallelism` and asserts that every one of its
/// `rows` rows was read exactly once. Returns the ranges.
async fn assert_covered_once(
    url: &str,
    table: &str,
    parallelism: u32,
    min_rows_per_range: u64,
    rows: usize,
) -> Vec<RangeSpec> {
    let mut conn = connect(url).await.expect("connect source");
    let ranges = plan_table_ranges(&mut conn, "public", table, parallelism, min_rows_per_range)
        .await
        .expect("plan");
    assert!(!ranges.is_empty());
    assert_eq!(ranges.first().unwrap().lo, None, "{ranges:?}");
    assert_eq!(ranges.last().unwrap().hi, None, "{ranges:?}");
    for (no, pair) in ranges.windows(2).enumerate() {
        assert_eq!(pair[0].no as usize, no);
        assert_eq!(pair[0].hi, pair[1].lo, "ranges tile: {ranges:?}");
        assert!(pair[0].hi.is_some());
    }
    let seen = read_ranges(url, table, &ranges).await;
    let twice: Vec<_> = seen.iter().filter(|(_, n)| **n != 1).collect();
    assert!(twice.is_empty(), "read more than once: {twice:?}");
    assert_eq!(seen.len(), rows, "{table}: every row read");
    ranges
}

/// Stale statistics give unbalanced ranges, never a gap or an overlap: half the analyzed keys are
/// gone and 100k new ones sort outside the old histogram, before and after it, under `"C"`
/// (upper case before lower case, which most other collations would not do).
#[tokio::test]
#[ignore = "needs Docker"]
async fn ranges_cover_every_row_once_with_c_collation_and_stale_stats() {
    let (_pg, src) = start_pg().await;
    exec(
        &src,
        "create table t(k text collate \"C\" primary key, v int) \
           with (autovacuum_enabled = false); \
         create publication pub for table t; \
         insert into t select 'k' || lpad(i::text, 6, '0'), i from generate_series(1, 200000) i; \
         analyze t; \
         delete from t where v % 2 = 0; \
         insert into t select 'A' || lpad(i::text, 6, '0'), i from generate_series(1, 50000) i; \
         insert into t select 'z' || lpad(i::text, 6, '0'), i from generate_series(1, 50000) i;",
    )
    .await;
    let ranges = assert_covered_once(&src, "t", 4, 10_000, 200_000).await;
    assert_eq!(ranges.len(), 4, "{ranges:?}");
    // The bounds came from the old histogram: none of the new keys' prefixes.
    assert!(
        ranges
            .iter()
            .filter_map(|r| r.lo.as_deref())
            .all(|lo| lo.starts_with('k')),
        "{ranges:?}"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn ranges_for_int_uuid_timestamptz_and_composite_keys() {
    let (_pg, src) = start_pg().await;
    exec(
        &src,
        "create table i(id int primary key, v int); \
         create table u(id uuid primary key, v int); \
         create table ts(at timestamptz primary key, v int); \
         create table c(a int, b text, v int, primary key (a, b)); \
         create publication pub for table i, u, ts, c; \
         insert into i select i, i from generate_series(1, 50000) i; \
         insert into u select md5(i::text)::uuid, i from generate_series(1, 50000) i; \
         insert into ts select timestamptz '2026-01-01 00:00:00.123456+00' + i * interval '1 minute 7 seconds', i \
           from generate_series(1, 50000) i; \
         insert into c select i / 7, 'b' || (i % 7), i from generate_series(1, 50000) i; \
         analyze i, u, ts, c;",
    )
    .await;
    for table in ["i", "u", "ts", "c"] {
        let ranges = assert_covered_once(&src, table, 4, 1_000, 50_000).await;
        assert_eq!(ranges.len(), 4, "{table}: {ranges:?}");
    }
    // Fewer ranges where the estimate asks for it.
    let ranges = assert_covered_once(&src, "i", 4, 20_000, 50_000).await;
    assert_eq!(ranges.len(), 2, "{ranges:?}");
}

/// Bounds of different lengths of a type without a collation (an int key over 1..=20000: about
/// 5000, 10000, 15000) are sorted by value, not by their text, where `10000` sorts before `5000`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn int_bounds_of_different_lengths_sort_by_value() {
    let (_pg, src) = start_pg().await;
    exec(
        &src,
        "create table n(id int primary key, v int); \
         create publication pub for table n; \
         insert into n select i, i from generate_series(1, 20000) i; \
         analyze n;",
    )
    .await;
    let ranges = assert_covered_once(&src, "n", 4, 1_000, 20_000).await;
    assert_eq!(ranges.len(), 4, "{ranges:?}");
    let bounds: Vec<i64> = ranges
        .iter()
        .filter_map(|r| r.lo.as_deref())
        .map(|b| b.parse().unwrap())
        .collect();
    assert!(bounds.windows(2).all(|w| w[0] < w[1]), "{bounds:?}");
    assert!(bounds[0] < 10_000 && bounds[2] >= 10_000, "{bounds:?}");
}

/// More ranges than the histogram has buckets: the repeated picks are deduplicated in the source,
/// so the plan has fewer ranges, still strictly increasing.
#[tokio::test]
#[ignore = "needs Docker"]
async fn duplicate_histogram_bounds_collapse() {
    let (_pg, src) = start_pg().await;
    exec(
        &src,
        "create table d(id int primary key, v int); \
         create publication pub for table d; \
         alter table d alter column id set statistics 2; \
         insert into d select i, i from generate_series(1, 50000) i; \
         analyze d;",
    )
    .await;
    let ranges = assert_covered_once(&src, "d", 16, 1_000, 50_000).await;
    assert!(
        (2..16).contains(&ranges.len()),
        "a few distinct bounds: {ranges:?}"
    );
    let bounds: Vec<i64> = ranges
        .iter()
        .filter_map(|r| r.lo.as_deref())
        .map(|b| b.parse().unwrap())
        .collect();
    assert!(bounds.windows(2).all(|w| w[0] < w[1]), "{bounds:?}");
}

/// No statistics: one range. Never analyzed (no estimate), and with an estimate (an index build
/// sets `reltuples`) but no `pg_stats` row. walle never analyzes it.
#[tokio::test]
#[ignore = "needs Docker"]
async fn never_analyzed_table_gets_one_range() {
    let log = LogBuf::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(log.clone())
            .with_ansi(false)
            .finish(),
    );
    let (_pg, src) = start_pg().await;
    exec(
        &src,
        "create table n(id int primary key, v int) with (autovacuum_enabled = false); \
         create table e(id int not null, v int) with (autovacuum_enabled = false); \
         create publication pub for table n, e; \
         insert into n select i, i from generate_series(1, 50000) i; \
         insert into e select i, i from generate_series(1, 50000) i; \
         create unique index e_id on e(id); \
         alter table e add primary key using index e_id;",
    )
    .await;
    // A row estimate without a histogram: `VACUUM` sets `reltuples` and reads no statistics
    // (`CREATE INDEX` set it too before Postgres 19).
    exec(&src, "vacuum e").await;
    let open = vec![RangeSpec {
        no: 0,
        lo: None,
        hi: None,
    }];
    for (table, reason) in [("n", "never analyzed"), ("e", "has no histogram")] {
        let before = log.text().len();
        let ranges = assert_covered_once(&src, table, 8, 1_000, 50_000).await;
        assert_eq!(ranges, open, "{table}");
        let logged = log.text()[before..].to_owned();
        assert!(
            logged.contains("INFO") && logged.contains("backfill reads the table in one range"),
            "{table}: {logged}"
        );
        assert!(logged.contains(reason), "{table}: {logged}");
    }
    let mut conn = PgConnection::connect(&src).await.unwrap();
    let analyzed: i64 = sqlx::query_scalar(
        "select count(*) from pg_stats where schemaname = 'public' and tablename in ('n', 'e')",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(analyzed, 0, "the planner analyzed nothing");
    let reltuples: f32 = sqlx::query_scalar("select reltuples from pg_class where relname = 'e'")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(reltuples > 0.0, "e has an estimate: {reltuples}");
}

/// The source's own session defaults do not leak into the plan: with `datestyle = 'SQL, DMY'` and
/// `standard_conforming_strings = off` set on the database, the bounds are still rendered as the
/// chunks parse them (ISO dates), and a key holding a backslash then a quote stays a value.
/// Postgres 19 refuses `standard_conforming_strings = off`, so there only the date style is set.
#[tokio::test]
#[ignore = "needs Docker"]
async fn ranges_are_planned_under_the_pinned_settings() {
    let (_pg, src) = start_pg().await;
    // Set up while `standard_conforming_strings` is still on: each `q` key ends in `\') or true
    // or ('`, which would close a literal quoted for `standard_conforming_strings = on` when read
    // with it off.
    exec(
        &src,
        "create table q(k text primary key, v int); \
         create table dt(d date primary key, v int); \
         create publication pub for table q, dt; \
         insert into q select format('k%s\\'') or true or (''', lpad(i::text, 6, '0')), i \
           from generate_series(1, 50000) i; \
         insert into dt select date '1900-01-01' + i, i from generate_series(1, 50000) i; \
         analyze q, dt; \
         alter database src set datestyle = 'SQL, DMY';",
    )
    .await;
    let mut conn = PgConnection::connect(&src).await.unwrap();
    let version: i32 = sqlx::query_scalar("select current_setting('server_version_num')::int")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let scs_off = version < 190_000;
    if scs_off {
        exec(
            &src,
            "alter database src set standard_conforming_strings = off",
        )
        .await;
    }
    drop(conn);
    let mut conn = PgConnection::connect(&src).await.unwrap();
    // sqlx (like etl's connection options) asks for `DateStyle = ISO` at connect, so a client
    // sees the date style only where it does not; `standard_conforming_strings` reaches it.
    let scs: String = sqlx::query_scalar("select current_setting('standard_conforming_strings')")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(scs, if scs_off { "off" } else { "on" });

    let ranges = assert_covered_once(&src, "q", 4, 1_000, 50_000).await;
    assert_eq!(ranges.len(), 4, "{ranges:?}");
    assert!(
        ranges
            .iter()
            .filter_map(|r| r.lo.as_deref())
            .all(|lo| lo.starts_with('k') && lo.ends_with("\\') or true or ('")),
        "the bounds are key values: {ranges:?}"
    );
    let ranges = assert_covered_once(&src, "dt", 4, 1_000, 50_000).await;
    assert_eq!(ranges.len(), 4, "{ranges:?}");
    for lo in ranges.iter().filter_map(|r| r.lo.as_deref()) {
        assert!(
            lo.len() == 10 && lo.as_bytes()[4] == b'-',
            "an ISO date: {lo:?}"
        );
    }
}

/// Captures a test's log lines.
#[derive(Clone, Default)]
struct LogBuf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
    type Writer = LogBuf;
    fn make_writer(&'a self) -> LogBuf {
        self.clone()
    }
}

impl LogBuf {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}
