//! Chunk sizing by measured bytes: the row limit of the next read follows the bytes per row the
//! earlier chunks of the range measured, so wide rows (TOASTed values) cannot make a chunk's
//! memory unbounded, and narrow rows still read in full chunks.

/// Rows of a range's first chunk, before any row has been measured.
pub(crate) const START_ROWS: u32 = 100;

/// A chunk's limit grows at most this factor over the one before; it shrinks at once.
const MAX_GROWTH: u32 = 4;

/// The weight of the newest chunk in the bytes per row average.
const ALPHA: f64 = 0.5;

/// One per range. The limit it gives is `target_bytes / bytes per row`, between 1 and the row cap.
#[derive(Debug, Clone)]
pub(crate) struct ChunkSizer {
    target_bytes: u64,
    max_rows: u32,
    limit: u32,
    /// The exponentially weighted average of bytes per row; `None` before the first measurement.
    ewma: Option<f64>,
}

impl ChunkSizer {
    pub fn new(target_bytes: u64, max_rows: u32) -> Self {
        let max_rows = max_rows.max(1);
        Self {
            target_bytes,
            max_rows,
            limit: START_ROWS.min(max_rows),
            ewma: None,
        }
    }

    /// The row limit of the next chunk (the key count of a follow-up chunk).
    pub fn limit(&self) -> u32 {
        self.limit
    }

    /// A chunk of `rows` rows measured `bytes`. A chunk without rows says nothing.
    pub fn observe(&mut self, rows: u32, bytes: u64) {
        if rows == 0 {
            return;
        }
        let per_row = bytes as f64 / f64::from(rows);
        let ewma = match self.ewma {
            Some(previous) => ALPHA * per_row + (1.0 - ALPHA) * previous,
            None => per_row,
        };
        self.ewma = Some(ewma);
        let fit = (self.target_bytes as f64 / ewma.max(1.0)).min(f64::from(self.max_rows));
        let grown = self.limit.saturating_mul(MAX_GROWTH);
        self.limit = (fit as u32).min(grown).clamp(1, self.max_rows);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const MIB: u64 = 1024 * 1024;

    #[test]
    fn starts_small_then_grows_by_at_most_4x() {
        let mut sizer = ChunkSizer::new(8 * MIB, 5000);
        let mut limits = vec![sizer.limit()];
        for _ in 0..3 {
            let rows = sizer.limit();
            sizer.observe(rows, u64::from(rows) * 100);
            limits.push(sizer.limit());
        }
        assert_eq!(limits, [100, 400, 1600, 5000]);
    }

    #[test]
    fn small_cap_bounds_the_first_limit() {
        assert_eq!(ChunkSizer::new(8 * MIB, 5).limit(), 5);
    }

    #[test]
    fn wide_rows_shrink_at_once() {
        let mut sizer = ChunkSizer::new(8 * MIB, 5000);
        sizer.observe(100, 100 * MIB);
        assert_eq!(sizer.limit(), 8);
    }

    #[test]
    fn empty_chunk_keeps_limit() {
        let mut sizer = ChunkSizer::new(8 * MIB, 5000);
        sizer.observe(100, 100 * 100);
        let before = sizer.limit();
        sizer.observe(0, 0);
        assert_eq!(sizer.limit(), before);
    }

    proptest! {
        #[test]
        fn limit_never_exceeds_cap_or_drops_below_one(
            target in 1u64..(1 << 32),
            cap in 1u32..1_000_000,
            chunks in proptest::collection::vec((0u32..2_000_000, 0u64..(1 << 40)), 0..40),
        ) {
            let mut sizer = ChunkSizer::new(target, cap);
            prop_assert!((1..=cap).contains(&sizer.limit()));
            for (rows, bytes) in chunks {
                let before = sizer.limit();
                sizer.observe(rows, bytes);
                prop_assert!((1..=cap).contains(&sizer.limit()));
                prop_assert!(sizer.limit() <= before.saturating_mul(MAX_GROWTH).min(cap));
            }
        }
    }
}
