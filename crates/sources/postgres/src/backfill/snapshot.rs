//! `pg_snapshot` parsing, 32 to 64-bit xid widening, visibility and the
//! dispatched-xid history.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

/// Default `XidHistory` window: 2^28 xids, 32 MiB of bits.
pub(crate) const DEFAULT_HISTORY_CAP: u64 = 1 << 28;

const WARN_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SnapshotParseError {
    #[error("malformed pg_snapshot {0:?}")]
    Malformed(String),
}

/// A snapshot as returned by `pg_current_snapshot()`, with 64-bit xids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgSnapshot {
    pub xmin: u64,
    pub xmax: u64,
    pub xip: BTreeSet<u64>,
}

impl PgSnapshot {
    /// Parses `"xmin:xmax:xip1,xip2"` (the xip list may be empty).
    pub fn parse(text: &str) -> Result<Self, SnapshotParseError> {
        let bad = || SnapshotParseError::Malformed(text.to_owned());
        let mut parts = text.splitn(3, ':');
        let (Some(xmin), Some(xmax), Some(xip)) = (parts.next(), parts.next(), parts.next()) else {
            return Err(bad());
        };
        let xmin: u64 = xmin.parse().map_err(|_| bad())?;
        let xmax: u64 = xmax.parse().map_err(|_| bad())?;
        if xmax < xmin {
            return Err(bad());
        }
        let mut set = BTreeSet::new();
        if !xip.is_empty() {
            for x in xip.split(',') {
                let x: u64 = x.parse().map_err(|_| bad())?;
                if x < xmin || x >= xmax {
                    return Err(bad());
                }
                set.insert(x);
            }
        }
        Ok(Self {
            xmin,
            xmax,
            xip: set,
        })
    }

    /// Whether a transaction with 64-bit xid `xid` is visible in this snapshot.
    pub fn visible(&self, xid: u64) -> bool {
        xid < self.xmin || (xid < self.xmax && !self.xip.contains(&xid))
    }
}

/// Widens a 32-bit xid to the unique 64-bit value congruent to it modulo 2^32
/// in `(reference - 2^31, reference + 2^31]`. When that value would be
/// negative (reference within 2^31 of zero), the result is clamped to
/// `xid as u64`, since no xid below zero exists.
pub(crate) fn widen(xid: u32, reference: u64) -> u64 {
    // Signed distance in [-2^31, 2^31 - 1]; the interval is half-open at the
    // bottom, so a distance of exactly -2^31 is +2^31.
    let d = i64::from(xid.wrapping_sub(reference as u32) as i32);
    let d = if d == i64::from(i32::MIN) { 1 << 31 } else { d };
    match u64::try_from(reference as i128 + i128::from(d)) {
        Ok(v) => v,
        Err(_) => u64::from(xid),
    }
}

/// What keeps an [`XidHistory`]'s floor where it is, named by the WARN when the cap is hit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HistoryHolder<'a> {
    /// No chunk snapshot was reported recently (or ever) and no chunk is in flight.
    Unreported,
    /// A backfill chunk read in flight: its window awaits its snapshot. The history must keep
    /// every xid from `holds_from` (the window's `opened_floor`) for it.
    ChunkReading {
        namespace: &'a str,
        table: &'a str,
        holds_from: u64,
        /// How many windows await their snapshot.
        reads: usize,
    },
    /// A backfill chunk whose read is done, awaiting insertion until the stream reaches its
    /// insert LSN. `holds_from` is its snapshot's xmin.
    ChunkInserting {
        namespace: &'a str,
        table: &'a str,
        holds_from: u64,
        /// How many windows await their snapshot.
        reads: usize,
    },
    /// A reported snapshot's xmin: a source transaction older than that xmin was still running.
    SnapshotXmin {
        xmin: u64,
        /// How many windows await their snapshot.
        reads: usize,
    },
}

/// Dense bitset of dispatched xids, from a floor upward.
#[derive(Debug)]
pub(crate) struct XidHistory {
    floor: u64,
    cap: u64,
    base: u64,
    words: Vec<u64>,
    last_warn: Option<Instant>,
}

impl XidHistory {
    /// `cap_xids` bounds the window `[floor, highest recorded]`.
    pub fn new(floor: u64, cap_xids: u64) -> Self {
        Self {
            floor,
            cap: cap_xids.max(1),
            base: floor & !63,
            words: Vec::new(),
            last_warn: None,
        }
    }

    /// Records a dispatched xid. A no-op below the floor. Past the cap, the
    /// floor advances (dropping whole leading words) so the window stays
    /// within the cap, and a WARN (at most once a minute) names what kept the
    /// floor down: `holder` is asked only then.
    pub fn record<'a>(&mut self, xid: u64, holder: impl FnOnce() -> HistoryHolder<'a>) {
        if xid < self.floor {
            return;
        }
        if xid - self.floor >= self.cap {
            self.warn_over_cap(xid, holder);
            self.raise_floor(xid + 1 - self.cap);
        }
        let idx = ((xid - self.base) / 64) as usize;
        if idx >= self.words.len() {
            self.words.resize(idx + 1, 0);
        }
        self.words[idx] |= 1 << ((xid - self.base) % 64);
    }

    /// `None` below the floor; otherwise whether `xid` was recorded.
    pub fn contains(&self, xid: u64) -> Option<bool> {
        if xid < self.floor {
            return None;
        }
        let off = xid - self.base;
        let bit = self
            .words
            .get((off / 64) as usize)
            .is_some_and(|w| w & (1 << (off % 64)) != 0);
        Some(bit)
    }

    /// Raises the floor to `xid` (never lowers it).
    pub fn prune_below(&mut self, xid: u64) {
        self.raise_floor(xid);
    }

    fn raise_floor(&mut self, new_floor: u64) {
        if new_floor <= self.floor {
            return;
        }
        self.floor = new_floor;
        let new_base = new_floor & !63;
        let drop_words = ((new_base - self.base) / 64) as usize;
        self.words.drain(..drop_words.min(self.words.len()));
        self.base = new_base;
    }

    fn warn_over_cap<'a>(&mut self, xid: u64, holder: impl FnOnce() -> HistoryHolder<'a>) {
        let now = Instant::now();
        if self
            .last_warn
            .is_some_and(|t| now.duration_since(t) < WARN_INTERVAL)
        {
            return;
        }
        self.last_warn = Some(now);
        let (floor, cap) = (self.floor, self.cap);
        match holder() {
            HistoryHolder::ChunkReading {
                namespace,
                table,
                holds_from,
                reads,
            } => tracing::warn!(
                floor,
                xid,
                cap,
                reads,
                oldest_chunk = %format_args!("{namespace}.{table}"),
                oldest_chunk_holds_from = holds_from,
                "backfill xid history over cap; held by backfill chunk reads in flight (the oldest \
                 read has not finished while the stream moved on); chunks whose snapshot falls \
                 below the raised floor are redone"
            ),
            HistoryHolder::ChunkInserting {
                namespace,
                table,
                holds_from,
                reads,
            } => tracing::warn!(
                floor,
                xid,
                cap,
                reads,
                oldest_chunk = %format_args!("{namespace}.{table}"),
                oldest_chunk_holds_from = holds_from,
                "backfill xid history over cap; held by a backfill chunk awaiting insertion (its \
                 read is done; the stream has not reached its insert LSN yet); chunks whose \
                 snapshot falls below the raised floor are redone"
            ),
            HistoryHolder::SnapshotXmin { xmin, reads } => tracing::warn!(
                floor,
                xid,
                cap,
                reads,
                xmin,
                "backfill xid history over cap; held by a chunk snapshot's old xmin: a \
                 long-running source transaction is holding back the backfill history"
            ),
            HistoryHolder::Unreported => tracing::warn!(
                floor,
                xid,
                cap,
                "backfill xid history over cap; no backfill chunk is in flight or has reported a \
                 snapshot recently, so nothing but the cap bounds it"
            ),
        }
    }

    pub fn floor(&self) -> u64 {
        self.floor
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn set(xs: &[u64]) -> BTreeSet<u64> {
        xs.iter().copied().collect()
    }

    #[test]
    fn parse_snapshot_forms() {
        let s = PgSnapshot::parse("10:20:").unwrap();
        assert_eq!((s.xmin, s.xmax, s.xip), (10, 20, set(&[])));
        let s = PgSnapshot::parse("10:20:12,15").unwrap();
        assert_eq!(s.xip, set(&[12, 15]));
        let big = (1u64 << 33) + 7;
        let s = PgSnapshot::parse(&format!("{big}:{}:{}", big + 10, big + 2)).unwrap();
        assert_eq!((s.xmin, s.xmax, s.xip), (big, big + 10, set(&[big + 2])));
        for bad in [
            "20:10:", "garbage", "", "1:2", "1:2:x", "10:20:25", "10:20:5", "10:20:20", "-1:2:",
        ] {
            assert!(PgSnapshot::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn visibility_rules() {
        let s = PgSnapshot::parse("100:110:103,105").unwrap();
        assert!(s.visible(99));
        assert!(!s.visible(103));
        assert!(s.visible(104));
        assert!(!s.visible(110));
        assert!(!s.visible(111));
    }

    #[test]
    fn widen_across_epoch_boundary() {
        let r = (1u64 << 32) + 5;
        assert_eq!(widen(u32::MAX - 2, r), (1u64 << 32) - 3);
        assert_eq!(widen(7, r), (1u64 << 32) + 7);
        assert_eq!(widen(u32::MAX, 3), u32::MAX as u64);
    }

    #[test]
    fn widen_interval_edges() {
        let x = (1u64 << 33) + 12345;
        // x == ref - 2^31 is excluded: it widens one epoch up.
        assert_eq!(widen(x as u32, x + (1 << 31)), x + (1 << 32));
        // x == ref + 2^31 is included.
        assert_eq!(widen(x as u32, x - (1 << 31)), x);
    }

    proptest! {
        #[test]
        fn history_matches_model(
            floor in 0u64..300,
            cap in 64u64..256,
            ops in proptest::collection::vec((any::<bool>(), 0u64..700), 1..80),
        ) {
            let mut h = XidHistory::new(floor, cap);
            let mut model = BTreeSet::new();
            let mut max = floor;
            for (is_record, x) in ops {
                if is_record {
                    h.record(x, || HistoryHolder::Unreported);
                    max = max.max(x);
                    model.insert(x);
                } else {
                    h.prune_below(x);
                }
                let f = h.floor();
                model.retain(|&v| v >= f);
                for v in f..=max + 64 {
                    prop_assert_eq!(h.contains(v), Some(model.contains(&v)), "xid {} floor {}", v, f);
                }
                if f > 0 {
                    prop_assert_eq!(h.contains(f - 1), None);
                }
            }
        }

        #[test]
        fn widen_roundtrips_within_half_range(
            x in (1u64 << 31)..(1u64 << 40),
            d in -(1i64 << 31)..(1i64 << 31),
        ) {
            let r = (x as i64 + d) as u64;
            prop_assert_eq!(widen(x as u32, r), x);
        }
    }

    #[test]
    fn visibility_uses_widened_xids() {
        let e1 = 1u64 << 32;
        let s = PgSnapshot::parse(&format!("{}:{}:{}", e1 - 2, e1 + 4, e1 + 1)).unwrap();
        let x = widen(u32::MAX - 5, s.xmax);
        assert_eq!(x, e1 - 6);
        assert!(s.visible(x));
        assert!(
            s.visible(widen(0, s.xmax)),
            "e1 is >= xmin, < xmax, not in xip"
        );
        assert!(!s.visible(widen(1, s.xmax)), "e1 + 1 is in xip");
        assert!(!s.visible(widen(5, s.xmax)), "e1 + 5 is >= xmax");
    }

    #[test]
    fn history_records_prunes_and_caps() {
        let mut h = XidHistory::new(1000, 64);
        assert_eq!(h.contains(999), None);
        assert_eq!(h.contains(1000), Some(false));
        h.record(1003, || HistoryHolder::Unreported);
        h.record(999, || HistoryHolder::Unreported);
        assert_eq!(h.contains(1003), Some(true));
        assert_eq!(h.contains(1004), Some(false));
        assert_eq!(h.contains(999), None);
        h.prune_below(1003);
        assert_eq!(h.floor(), 1003);
        assert_eq!(h.contains(1002), None);
        assert_eq!(h.contains(1003), Some(true));
        h.prune_below(1000);
        assert_eq!(h.floor(), 1003);

        let mut h = XidHistory::new(0, 64);
        h.record(3, || HistoryHolder::Unreported);
        h.record(100, || HistoryHolder::Unreported);
        assert_eq!(h.contains(3), None);
        assert!(h.floor() > 3 && 100 - h.floor() < 64);
        assert_eq!(h.contains(100), Some(true));
        h.record(100_000, || HistoryHolder::Unreported);
        assert_eq!(h.contains(100), None);
        assert_eq!(h.contains(100_000), Some(true));
        assert!(h.words.len() <= 3);
    }
}
