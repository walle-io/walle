//! The backfill order check of `e2e.rs` (`assert_backfill_order`), generalized to any key type and
//! version column, with a check that every backfilled row is a full image.

use std::collections::HashMap;
use std::fmt::Debug;
use std::hash::Hash;

use walle_core::{Change, Op, Origin, Value};

use super::distinct;

/// What [`assert_backfill_order`] checks on one table. Writers only ever run
/// `version = version + 1`, so per key the version orders the row's states, and a row read by a
/// chunk carries the version of the last transaction its snapshot saw.
pub struct OrderCheck<'a, K> {
    pub table: &'a str,
    /// The key of a change of `table`.
    pub key: &'a dyn Fn(&Change) -> K,
    /// The position of the `version` column in a row.
    pub version_col: usize,
    /// Columns every `read` row must carry with a value (not NULL): a backfilled row is the
    /// whole row, never the partial image of an update that left a TOASTed value out.
    pub full_image: &'a [usize],
}

/// The `version` of `change`'s row (`None` for a delete).
fn version(change: &Change, col: usize) -> Option<i64> {
    let row = change.after.as_ref()?;
    match row.0.get(col) {
        Some(Value::Int(v)) => Some(*v),
        other => panic!("version column {col}: unexpected value {other:?} in {row:?}"),
    }
}

/// Asserts the backfill guarantees on what a pipeline received for `check.table`, given the
/// source's rows at the end (`key → version`). Duplicates of a redelivery are removed first (the
/// first delivery of each idempotency key counts). For every key:
/// - (a) a `Read` row with version r comes after every stream change with version ≤ r (the
///   changes its snapshot saw) and before every stream change with version > r (the changes it
///   did not see); in particular no `Read` row comes after a newer stream change. Stream changes
///   come in increasing version order.
/// - (b) the last delivered state equals the source row (or the key is deleted).
/// - (c) every source row was delivered at least once, by a `Read` row or a stream change.
/// - (d) every `Read` row carries a value in each of `check.full_image`'s columns.
pub fn assert_backfill_order<K>(
    changes: &[Change],
    check: &OrderCheck<'_, K>,
    final_rows: &HashMap<K, i64>,
) where
    K: Eq + Hash + Debug + Clone,
{
    let mut per_key: HashMap<K, Vec<(Op, Option<i64>)>> = HashMap::new();
    for change in distinct(changes) {
        if change.table != check.table {
            continue;
        }
        let read = change.op == Op::Read;
        assert_eq!(
            read,
            matches!(change.origin, Origin::Backfill { .. }),
            "op {:?} with origin {:?}",
            change.op,
            change.origin
        );
        if read {
            let row = change.after.as_ref().expect("a read row has a row");
            for col in check.full_image {
                assert!(
                    !matches!(row.0.get(*col), None | Some(Value::Null)),
                    "(d) key {:?}: read row without column {col}: {row:?}",
                    (check.key)(change)
                );
            }
        }
        per_key
            .entry((check.key)(change))
            .or_default()
            .push((change.op, version(change, check.version_col)));
    }
    for (key, history) in &per_key {
        let stream: Vec<Option<i64>> = history
            .iter()
            .filter(|(op, _)| *op != Op::Read)
            .map(|(_, v)| *v)
            .collect();
        for pair in stream.windows(2) {
            if let [Some(a), Some(b)] = pair {
                assert!(
                    a < b,
                    "key {key:?}: stream versions out of order: {history:?}"
                );
            }
        }
        for (i, (op, version)) in history.iter().enumerate() {
            if *op != Op::Read {
                continue;
            }
            let r = version.unwrap_or_else(|| panic!("key {key:?}: read row without a row"));
            for (other, v) in &history[..i] {
                if let (false, Some(v)) = (*other == Op::Read, v) {
                    assert!(
                        *v <= r,
                        "key {key:?}: read row (version {r}) after a newer stream change \
                         (version {v}): {history:?}"
                    );
                }
            }
            for (other, v) in &history[i + 1..] {
                if let (false, Some(v)) = (*other == Op::Read, v) {
                    assert!(
                        *v > r,
                        "key {key:?}: stream change (version {v}) seen by the read row's snapshot \
                         (version {r}) delivered after it: {history:?}"
                    );
                }
            }
        }
    }
    for (key, version) in final_rows {
        let history = per_key
            .get(key)
            .unwrap_or_else(|| panic!("(c) key {key:?} (version {version}) was never delivered"));
        let (_, last) = history.last().expect("non-empty history");
        assert_eq!(
            *last,
            Some(*version),
            "(b) key {key:?}: last delivered state differs from the source: {history:?}"
        );
    }
    for (key, history) in &per_key {
        if !final_rows.contains_key(key) {
            assert_eq!(
                history.last().map(|(op, _)| *op),
                Some(Op::Delete),
                "(b) key {key:?} is not in the source but its last change is not a delete"
            );
        }
    }
}
