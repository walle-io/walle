//! Range planning: splits a table into key ranges on its first key column from the column's
//! statistics, so its chunks can be read as several keyset scans.
//!
//! A range `[lo, hi)` bounds the first key column: `k1 >= lo and k1 < hi`, with an open end for
//! the first and the last range. The ranges partition the key space exactly when the bounds are
//! strictly increasing under the comparison the chunk's `WHERE` uses. So the bounds, picked from
//! `pg_stats.histogram_bounds`, are sorted and deduplicated in the source with the column's own
//! collation and checked strictly increasing there before the plan is stored. Statistics only
//! decide where the bounds fall, never whether a row is covered: a stale or skewed histogram gives
//! unbalanced ranges, never a gap or an overlap.
//!
//! Everything here reads the catalogs and statistics (`pg_stats`, `pg_attribute`,
//! `pg_collation`) or sorts literal values: no `TABLESAMPLE`, no `ANALYZE`, no table read. A table
//! without statistics gets one range, and an INFO log says why; an operator can `ANALYZE` it.

use sqlx::{AssertSqlSafe, Connection, PgConnection, Row, raw_sql};
use walle_core::backfill::RangeSpec;

use super::chunk::{ChunkError, quote_ident, quote_literal};
use super::key::ResolvedKey;
use crate::seed::PINNED_SETTINGS;

/// The one range over the whole table.
pub(crate) fn single_range() -> Vec<RangeSpec> {
    vec![RangeSpec {
        no: 0,
        lo: None,
        hi: None,
    }]
}

/// How many ranges a table is read in: `parallelism`, but no more than one per
/// `min_rows_per_range` estimated rows, and at least one. Without an estimate, one.
pub(crate) fn range_count(
    parallelism: u32,
    estimated_rows: Option<u64>,
    min_rows_per_range: u64,
) -> u32 {
    let Some(rows) = estimated_rows else {
        return 1;
    };
    let by_rows = rows / min_rows_per_range.max(1);
    u32::try_from(by_rows)
        .unwrap_or(u32::MAX)
        .min(parallelism)
        .max(1)
}

/// `n - 1` bounds picked evenly from `histogram` (a column's `histogram_bounds`, ascending): the
/// `j/n` quantiles of the rows it describes. Empty for `n <= 1` or an empty histogram.
fn pick_bounds(histogram: &[String], n: u32) -> Vec<String> {
    let m = histogram.len() as u64;
    if n <= 1 || m < 2 {
        return Vec::new();
    }
    let n = u64::from(n);
    // Bounds `0..m` delimit `m - 1` buckets of equal row counts: the `j/n` quantile sits at
    // `j * (m - 1) / n`, rounded to the nearest bound.
    (1..n)
        .map(|j| {
            let at = (2 * j * (m - 1) + n) / (2 * n);
            histogram[at as usize].clone()
        })
        .collect()
}

/// The ranges between strictly increasing `bounds`: `[None, b1), [b1, b2), ..., [bk, None)`.
fn ranges_between(bounds: Vec<String>) -> Vec<RangeSpec> {
    let mut lo = None;
    let mut ranges = Vec::with_capacity(bounds.len() + 1);
    for (no, hi) in bounds.into_iter().enumerate() {
        ranges.push(RangeSpec {
            no: no as u32,
            lo: lo.take(),
            hi: Some(hi.clone()),
        });
        lo = Some(hi);
    }
    ranges.push(RangeSpec {
        no: ranges.len() as u32,
        lo,
        hi: None,
    });
    ranges
}

/// The predicate of `spec` on the first key column `first_key` (`(attname, format_type)`):
/// `("k1" >= 'lo'::type collate c) and ("k1" < 'hi'::type collate c)`, each end only when
/// bounded, its literal quoted and cast like the keyset bound. `collation` is the column's
/// collation as a quoted, qualified name (`"pg_catalog"."C"`), `None` for a type that has none.
/// `None` for the open range, or a bound or name that holds a NUL (which no output text does).
pub(crate) fn range_predicate(
    spec: &RangeSpec,
    first_key: &(String, String),
    collation: Option<&str>,
) -> Option<String> {
    let (name, format_type) = first_key;
    let column = quote_ident(name)?;
    let collate = collation.map_or_else(String::new, |c| format!(" collate {c}"));
    let bound = |op: &str, text: &str| {
        quote_literal(text)
            .map(|literal| format!("({column} {op} {literal}::{format_type}{collate})"))
    };
    let mut parts = Vec::with_capacity(2);
    if let Some(lo) = &spec.lo {
        parts.push(bound(">=", lo)?);
    }
    if let Some(hi) = &spec.hi {
        parts.push(bound("<", hi)?);
    }
    (!parts.is_empty()).then(|| parts.join(" and "))
}

/// The collation of column `attname` of table `table_oid` as a quoted, qualified name; `None` when
/// its type is not collatable.
pub(crate) async fn column_collation(
    conn: &mut PgConnection,
    table_oid: i64,
    attname: &str,
) -> Result<Option<String>, sqlx::Error> {
    let row = sqlx::query(
        "select cn.nspname::text as nspname, c.collname::text as collname \
         from pg_catalog.pg_attribute a \
         join pg_catalog.pg_collation c on c.oid = a.attcollation \
         join pg_catalog.pg_namespace cn on cn.oid = c.collnamespace \
         where a.attrelid = $1::int8::oid and a.attname::text = $2 and not a.attisdropped",
    )
    .bind(table_oid)
    .bind(attname)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let nspname: String = row.try_get("nspname")?;
    let collname: String = row.try_get("collname")?;
    Ok(quote_ident(&nspname)
        .zip(quote_ident(&collname))
        .map(|(n, c)| format!("{n}.{c}")))
}

/// The key ranges to read table `table_oid` in with `key`: [`range_count`] ranges with bounds from
/// the first key column's histogram, checked in the source (see the module docs). One range when
/// `range_count` is 1 (with no read), and, with an INFO log naming the reason, when a split was
/// asked for but the table was never analyzed (no estimate), the column has no histogram, or the
/// bounds fail the check.
///
/// The statistics and check queries run in a read-only transaction with the chunk transaction's
/// pinned settings (`standard_conforming_strings`, `datestyle`, `timezone`, ...): the bounds are
/// rendered exactly as chunks parse them back, and quoted literals mean what they say.
pub(crate) async fn plan_ranges(
    conn: &mut PgConnection,
    table_oid: u32,
    key: &ResolvedKey,
    parallelism: u32,
    estimated_rows: Option<u64>,
    min_rows_per_range: u64,
) -> Result<Vec<RangeSpec>, ChunkError> {
    let n = range_count(parallelism, estimated_rows, min_rows_per_range);
    if parallelism > 1 && estimated_rows.is_none() {
        tracing::info!(
            table_oid,
            parallelism,
            reason = NEVER_ANALYZED,
            "backfill reads the table in one range"
        );
        return Ok(single_range());
    }
    let Some(first_key) = key.columns.first().filter(|_| n > 1) else {
        return Ok(single_range());
    };
    match split(conn, table_oid, first_key, n).await? {
        Ok(ranges) => Ok(ranges),
        Err(why) => {
            tracing::info!(
                table_oid,
                column = %first_key.0,
                ranges = n,
                reason = %why,
                "backfill reads the table in one range"
            );
            Ok(single_range())
        }
    }
}

/// Why a table with no row estimate gets one range.
pub(crate) const NEVER_ANALYZED: &str =
    "the table was never analyzed, so it has no row estimate (ANALYZE it to split it)";

/// The ranges of [`plan_ranges`] for `n > 1`, or why the table gets one range. A query the server
/// refuses (a type its histogram text does not cast back to, say) is a reason, not a failure; a
/// connection failure is a failure.
async fn split(
    conn: &mut PgConnection,
    table_oid: u32,
    (attname, format_type): &(String, String),
    n: u32,
) -> Result<Result<Vec<RangeSpec>, String>, ChunkError> {
    // Rolled back when dropped: nothing of it outlives the plan.
    let mut tx = conn.begin_with("BEGIN READ ONLY").await?;
    let mut planned = Ok(());
    // `search_path` stays the session's: `format_type` was rendered under it.
    for setting in PINNED_SETTINGS
        .iter()
        .filter(|s| !s.contains("search_path"))
    {
        if let Err(e) = raw_sql(*setting).execute(&mut *tx).await {
            planned = Err(e);
            break;
        }
    }
    let result = match planned {
        Ok(()) => split_in_source(&mut tx, table_oid, attname, format_type, n).await,
        Err(e) => Err(e),
    };
    let _ = tx.rollback().await;
    match result {
        Ok(result) => Ok(result),
        Err(sqlx::Error::Database(db)) => Ok(Err(format!(
            "reading or checking its bounds failed: {}",
            db.message()
        ))),
        Err(e) => Err(ChunkError::Source(e)),
    }
}

async fn split_in_source(
    conn: &mut PgConnection,
    table_oid: u32,
    attname: &str,
    format_type: &str,
    n: u32,
) -> Result<Result<Vec<RangeSpec>, String>, sqlx::Error> {
    if format_type.ends_with("[]") {
        // The histogram of an array column would cast to a flattened array.
        return Ok(Err(format!("its first key column {attname:?} is an array")));
    }
    // The table's own statistics (not its inheritance tree's), by name as `pg_stats` keys them.
    let histogram: Option<String> = sqlx::query_scalar(
        "select s.histogram_bounds::text \
         from pg_catalog.pg_class c \
         join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
         join pg_catalog.pg_stats s \
           on s.schemaname = n.nspname and s.tablename = c.relname \
         where c.oid = $1::int8::oid and s.attname::text = $2 and not s.inherited",
    )
    .bind(i64::from(table_oid))
    .bind(attname)
    .fetch_optional(&mut *conn)
    .await?
    .flatten();
    let Some(histogram) = histogram else {
        return Ok(Err(format!(
            "its first key column {attname:?} has no histogram in pg_stats (ANALYZE the table \
             to split it)"
        )));
    };
    // The histogram's values as the column's output text, in histogram order. `format_type` is
    // the catalog's own rendering of the column type, as the keyset bound casts to.
    let values: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "select v::text from unnest($1::text::{format_type}[]) with ordinality as h(v, i) \
         order by i"
    )))
    .bind(&histogram)
    .fetch_all(&mut *conn)
    .await?;
    let picks = pick_bounds(&values, n);
    if picks.is_empty() {
        return Ok(Err(format!(
            "the histogram of its first key column {attname:?} has fewer than two bounds"
        )));
    }
    let mut literals = Vec::with_capacity(picks.len());
    for pick in &picks {
        let Some(literal) = quote_literal(pick) else {
            return Ok(Err("a histogram bound holds a NUL".to_owned()));
        };
        literals.push(format!("({literal}::{format_type})"));
    }
    let table_oid = i64::from(table_oid);
    let collate = column_collation(conn, table_oid, attname)
        .await?
        .map_or_else(String::new, |c| format!(" collate {c}"));
    // Sorted and deduplicated with the column's collation, and checked strictly increasing under
    // the comparison the range predicate uses: only then do the ranges partition the key space.
    // The output is named `bound`, not `v`: a bare `order by v` (a type without a collation)
    // would sort by the output column, the text, where `10000` comes before `5000`.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "select v::text as bound, \
           coalesce(lag(v) over (order by v{collate}) < v{collate}, true) as increasing \
         from (select distinct v{collate} as v from (values {}) as p(v)) as d \
         order by d.v{collate}",
        literals.join(", ")
    )))
    .fetch_all(&mut *conn)
    .await?;
    let mut bounds = Vec::with_capacity(rows.len());
    for row in rows {
        let v: Option<String> = row.try_get("bound")?;
        let increasing: bool = row.try_get("increasing")?;
        let Some(v) = v.filter(|_| increasing) else {
            return Ok(Err(format!(
                "its bounds are not strictly increasing under the collation of {attname:?}"
            )));
        };
        if v.contains('\0') {
            return Ok(Err("a histogram bound holds a NUL".to_owned()));
        }
        bounds.push(v);
    }
    Ok(Ok(ranges_between(bounds)))
}

/// [`plan_ranges`] for `namespace.table` in its own key (the primary key, else the replica
/// identity index) and its `pg_class.reltuples` estimate: what the manager's probe plans. For the
/// crate's integration tests.
#[cfg(feature = "testing")]
pub async fn plan_table_ranges(
    conn: &mut PgConnection,
    namespace: &str,
    table: &str,
    parallelism: u32,
    min_rows_per_range: u64,
) -> Result<Vec<RangeSpec>, ChunkError> {
    let (oid, reltuples): (i64, f64) = sqlx::query_as(
        "select c.oid::int8, c.reltuples::float8 from pg_catalog.pg_class c \
         join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
         where n.nspname::text = $1 and c.relname::text = $2",
    )
    .bind(namespace)
    .bind(table)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or(ChunkError::NotPublished)?;
    let catalog = crate::seed::read_catalog_table(conn, oid).await?;
    let indexes = super::key::read_catalog_indexes(conn, oid).await?;
    let key = super::key::resolve_key(&catalog, &indexes, None)?;
    let estimate = (reltuples >= 0.0).then_some(reltuples as u64);
    plan_ranges(
        conn,
        catalog.oid,
        &key,
        parallelism,
        estimate,
        min_rows_per_range,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(no: u32, lo: Option<&str>, hi: Option<&str>) -> RangeSpec {
        RangeSpec {
            no,
            lo: lo.map(str::to_owned),
            hi: hi.map(str::to_owned),
        }
    }

    fn id(typ: &str) -> (String, String) {
        ("id".to_owned(), typ.to_owned())
    }

    #[test]
    fn predicate_open_ends() {
        assert_eq!(
            range_predicate(&spec(0, None, None), &id("integer"), None),
            None
        );
        assert_eq!(
            range_predicate(&spec(0, None, Some("10")), &id("integer"), None).as_deref(),
            Some("(\"id\" < '10'::integer)")
        );
        assert_eq!(
            range_predicate(&spec(1, Some("10"), None), &id("integer"), None).as_deref(),
            Some("(\"id\" >= '10'::integer)")
        );
        assert_eq!(
            range_predicate(&spec(1, Some("10"), Some("20")), &id("bigint"), None).as_deref(),
            Some("(\"id\" >= '10'::bigint) and (\"id\" < '20'::bigint)")
        );
    }

    #[test]
    fn predicate_quotes_and_casts_like_the_keyset_bound() {
        let key = ("we\"ird".to_owned(), "character varying(20)".to_owned());
        assert_eq!(
            range_predicate(
                &spec(1, Some("it's"), Some(r"a\b")),
                &key,
                Some("\"pg_catalog\".\"C\"")
            )
            .as_deref(),
            Some(
                "(\"we\"\"ird\" >= 'it''s'::character varying(20) collate \"pg_catalog\".\"C\") \
                 and (\"we\"\"ird\" < 'a\\b'::character varying(20) collate \"pg_catalog\".\"C\")"
            )
        );
        // A timestamp's text is cast to the column's type, never compared as text.
        assert_eq!(
            range_predicate(
                &spec(2, Some("2026-01-01 00:00:00+00"), None),
                &id("timestamp with time zone"),
                None
            )
            .as_deref(),
            Some("(\"id\" >= '2026-01-01 00:00:00+00'::timestamp with time zone)")
        );
        // No output text holds a NUL: refused rather than quoted.
        assert_eq!(
            range_predicate(&spec(1, Some("a\0"), None), &id("text"), None),
            None
        );
    }

    #[test]
    fn n_respects_min_rows_per_range() {
        assert_eq!(range_count(1, Some(10_000_000), 100_000), 1);
        assert_eq!(range_count(4, Some(10_000_000), 100_000), 4);
        assert_eq!(range_count(4, Some(250_000), 100_000), 2);
        assert_eq!(range_count(4, Some(199_999), 100_000), 1);
        assert_eq!(range_count(4, Some(99_999), 100_000), 1);
        assert_eq!(range_count(4, Some(0), 100_000), 1);
        assert_eq!(range_count(64, Some(u64::MAX), 1), 64);
        // Zero is treated as one, never a division by zero or no range.
        assert_eq!(range_count(0, Some(10_000_000), 100_000), 1);
        assert_eq!(range_count(3, Some(10), 0), 3);
    }

    #[test]
    fn one_range_without_stats() {
        // No estimate (never analyzed): one range, so the planner reads nothing.
        assert_eq!(range_count(8, None, 100_000), 1);
        // No histogram (or one bound): no bound to split on.
        assert!(pick_bounds(&[], 4).is_empty());
        assert!(pick_bounds(&["1".to_owned()], 4).is_empty());
        assert_eq!(ranges_between(Vec::new()), single_range());
    }

    #[test]
    fn bounds_are_picked_evenly_and_ranges_tile_them() {
        let histogram: Vec<String> = (0..=100).map(|i| i.to_string()).collect();
        assert_eq!(pick_bounds(&histogram, 4), ["25", "50", "75"]);
        assert_eq!(pick_bounds(&histogram, 2), ["50"]);
        assert!(pick_bounds(&histogram, 1).is_empty());
        // More ranges than buckets repeats bounds; the source deduplicates them.
        let small = ["a".to_owned(), "b".to_owned()];
        assert_eq!(pick_bounds(&small, 4), ["a", "b", "b"]);
        assert_eq!(
            ranges_between(vec!["25".into(), "50".into()]),
            [
                spec(0, None, Some("25")),
                spec(1, Some("25"), Some("50")),
                spec(2, Some("50"), None),
            ]
        );
    }
}
