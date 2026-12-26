//! What an `at_most_once` replay lost: changes whose offsets it committed, or may have committed,
//! and that did not reach the target, or may not have. No run of the replay sends them again.
//!
//! **Which.** A batch whose sink call did not take all of it, one dropped between its commit and
//! the sink's answer (a cancel, a lost lease, a panic), and one whose commit's outcome is not
//! known. The other delivery guarantees lose nothing.
//!
//! **Once each.** A loss is a range of one partition, and losses of a partition do not overlap: a
//! run starts where the one before it committed. There is one exception, a commit of unknown
//! outcome that did not land: the next run reads the batch again. So a run says where it goes on
//! ([`LossReport::resent`]), which takes back what was counted from there on, and a range reported
//! again, or late, is joined with what it overlaps ([`LossReport::apply`]). Storing a report twice
//! is storing it once, and no offset is forgotten. The count is never below what was lost, with one
//! exception, beyond [`MAX_PER_PARTITION`]: joined ranges hold what lay between them, and a loss
//! told late from there cannot be told from one that is known. It is in the range, and not counted.

use serde::{Deserialize, Serialize};

use crate::log::Offset;

/// The most ranges kept for one partition; beyond it the oldest are joined. Each takes a run of
/// its own that lost something, so there are more only after as many takeovers.
const MAX_PER_PARTITION: usize = 8;

/// Changes of one partition that a replay committed, or may have, and that may not have reached the
/// target. A new replay of `[from, to)` with the same tables and keys sends them all; it may hold
/// others too, which were delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Undelivered {
    pub partition: u32,
    pub from: Offset,
    pub to: Offset,
    /// How many of the changes in the range.
    pub changes: u64,
}

impl Undelivered {
    fn len(&self) -> u64 {
        self.to.0 - self.from.0
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.partition == other.partition && self.from < other.to && other.from < self.to
    }
}

/// What a run of a replay tells of its losses, to be stored in the order it happened.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LossReport {
    /// Partitions the run goes on in, from this offset: nothing from there on is lost yet.
    pub resent: Vec<(u32, Offset)>,
    /// What it lost after that.
    pub lost: Vec<Undelivered>,
}

impl LossReport {
    pub fn is_empty(&self) -> bool {
        self.resent.is_empty() && self.lost.is_empty()
    }

    /// Adds what the same run told after this.
    pub fn extend(&mut self, later: Self) {
        self.resent.extend(later.resent);
        self.lost.extend(later.lost);
    }

    /// For a store, holding the replay's row: `undelivered` with this in it, ordered by partition
    /// and offset.
    pub fn apply(&self, undelivered: &mut Vec<Undelivered>) {
        for &(partition, cursor) in &self.resent {
            undelivered.retain(|u| u.partition != partition || u.from < cursor);
        }
        for lost in &self.lost {
            add(undelivered, *lost);
        }
        undelivered.sort_unstable_by_key(|u| (u.partition, u.from));
    }
}

/// `undelivered`, whose ranges of a partition are disjoint, with `lost`: joined with what it
/// overlaps into one range over all of it.
fn add(undelivered: &mut Vec<Undelivered>, mut lost: Undelivered) {
    let told = lost;
    // The count is not known when ranges overlap, only its bounds. Every change of `told` may be
    // new where `told` reaches past what is known, and none is elsewhere; and the other way round.
    // The smaller of the two is still no less than there are, and no more than the offsets.
    let (mut known, mut overlap, mut known_new) = (0, 0, 0);
    undelivered.retain(|u| {
        if !u.overlaps(&told) {
            return true;
        }
        lost.from = lost.from.min(u.from);
        lost.to = lost.to.max(u.to);
        let shared = u.to.min(told.to).0 - u.from.max(told.from).0;
        known += u.changes;
        overlap += shared;
        known_new += u.changes.min(u.len() - shared);
        false
    });
    let grown = known + told.changes.min(told.len() - overlap);
    // Never less than was known, whatever a report says.
    lost.changes = grown
        .min(told.changes + known_new)
        .max(known)
        .max(told.changes);
    undelivered.push(lost);
    let of = |u: &&Undelivered| u.partition == lost.partition;
    if undelivered.iter().filter(of).count() > MAX_PER_PARTITION {
        let mut oldest: Vec<Undelivered> = undelivered.iter().filter(of).copied().collect();
        oldest.sort_unstable_by_key(|u| u.from);
        let (first, second) = (oldest[0], oldest[1]);
        undelivered.retain(|u| *u != first && *u != second);
        undelivered.push(Undelivered {
            to: second.to,
            changes: first.changes + second.changes,
            ..first
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(partition: u32, from: u64, to: u64, changes: u64) -> Undelivered {
        Undelivered {
            partition,
            from: Offset(from),
            to: Offset(to),
            changes,
        }
    }

    fn lost(lost: &[Undelivered]) -> LossReport {
        LossReport {
            lost: lost.to_vec(),
            ..LossReport::default()
        }
    }

    #[test]
    fn losses_add_up_over_partitions_and_runs() {
        let mut all = Vec::new();
        lost(&[at(1, 4, 8, 3), at(0, 0, 4, 4)]).apply(&mut all);
        lost(&[at(0, 8, 12, 2)]).apply(&mut all);
        assert_eq!(all, [at(0, 0, 4, 4), at(0, 8, 12, 2), at(1, 4, 8, 3)]);
    }

    #[test]
    fn a_report_stored_twice_counts_once() {
        let mut all = Vec::new();
        let report = LossReport {
            resent: vec![(0, Offset(3))],
            lost: vec![at(0, 4, 8, 3), at(1, 0, 2, 2)],
        };
        report.apply(&mut all);
        let once = all.clone();
        report.apply(&mut all);
        assert_eq!(all, once);
    }

    /// The commit did not land after all, and the next run lost some of the same batch: whichever
    /// is told first, no change counts twice, and none is left out.
    #[test]
    fn what_a_later_run_reads_again_is_not_lost_twice() {
        let (first, second) = (at(0, 4, 8, 4), at(0, 4, 6, 2));
        let resumed = LossReport {
            resent: vec![(0, Offset(4))],
            lost: vec![second],
        };
        let mut all = vec![at(0, 0, 2, 1), first, at(1, 6, 7, 1)];
        resumed.apply(&mut all);
        assert_eq!(all, [at(0, 0, 2, 1), second, at(1, 6, 7, 1)]);
        // Told late, it cannot be told apart from a loss that stands.
        lost(&[first]).apply(&mut all);
        assert_eq!(all, [at(0, 0, 2, 1), first, at(1, 6, 7, 1)]);
    }

    #[test]
    fn a_late_report_leaves_other_losses_alone() {
        let mut all = vec![at(0, 8, 12, 4)];
        lost(&[at(0, 4, 8, 4)]).apply(&mut all);
        assert_eq!(all, [at(0, 4, 8, 4), at(0, 8, 12, 4)]);
        // One that spans several is at least as large as they are.
        lost(&[at(0, 6, 10, 3)]).apply(&mut all);
        assert_eq!(all, [at(0, 4, 12, 8)]);
    }

    /// A loss inside one that is known adds nothing, and takes nothing away.
    #[test]
    fn a_loss_within_a_known_one_changes_nothing() {
        let mut all = vec![at(0, 4, 8, 4)];
        lost(&[at(0, 6, 7, 1)]).apply(&mut all);
        assert_eq!(all, [at(0, 4, 8, 4)]);
        // One that reaches past it adds the offsets that are new.
        lost(&[at(0, 6, 10, 4)]).apply(&mut all);
        assert_eq!(all, [at(0, 4, 10, 6)]);
    }

    /// Told again after the oldest were joined, a loss is within the joined range.
    #[test]
    fn a_joined_loss_told_again_changes_nothing() {
        let each: Vec<_> = (0..9).map(|n| at(0, n * 10, n * 10 + 5, 5)).collect();
        let mut all = Vec::new();
        lost(&each).apply(&mut all);
        assert_eq!(all[0], at(0, 0, 15, 10));
        let joined = all.clone();
        for again in &each {
            lost(&[*again]).apply(&mut all);
            assert_eq!(all, joined, "{again:?}");
        }
    }

    const OFFSETS: u64 = 160;

    /// What is stored, checked for its shape: per partition ordered, disjoint, bounded, and never
    /// more changes than offsets. Returns the count.
    fn checked(all: &[Undelivered]) -> u64 {
        for two in all.windows(2) {
            let (a, b) = (two[0], two[1]);
            assert!(
                (a.partition, a.to) <= (b.partition, b.from) || a.partition < b.partition,
                "{all:?}"
            );
        }
        for u in all {
            assert!(u.changes <= u.to.0 - u.from.0, "{u:?}");
            let of = all.iter().filter(|o| o.partition == u.partition);
            assert!(of.count() <= MAX_PER_PARTITION);
        }
        all.iter().map(|u| u.changes).sum()
    }

    fn covered(all: &[Undelivered], partition: u32, offset: u64) -> bool {
        all.iter()
            .any(|u| u.partition == partition && (u.from.0..u.to.0).contains(&offset))
    }

    proptest::proptest! {
        /// Against the model of a set of lost offsets, of which each report tells those in a range:
        /// in any order, overlapping and repeated, no lost offset is forgotten, the count is never
        /// above the offsets it covers, and it never falls, except by what is taken back. Nor is
        /// it below what was told, in a partition where nothing was joined across a gap.
        #[test]
        fn no_lost_offset_is_forgotten(
            is_lost in proptest::collection::vec(
                proptest::bool::weighted(0.7), 2 * OFFSETS as usize,
            ),
            reports in proptest::collection::vec(
                (0..2u32, 0..OFFSETS, 1..25u64, proptest::bool::weighted(0.1)), 1..60,
            ),
        ) {
            let is_lost = |p: u32, o: u64| is_lost[(u64::from(p) * OFFSETS + o) as usize];
            let mut all = Vec::new();
            let mut told = std::collections::BTreeSet::new();
            let mut since_taken_back = Vec::new();
            let mut gap = [false; 2];
            for (partition, from, len, resent) in reports {
                if resent {
                    let resent = vec![(partition, Offset(from))];
                    LossReport { resent, lost: vec![] }.apply(&mut all);
                    told.retain(|(p, o)| *p != partition || *o < from);
                    since_taken_back.clear();
                    checked(&all);
                } else {
                    let to = (from + len).min(OFFSETS);
                    let offsets: Vec<u64> = (from..to).filter(|o| is_lost(partition, *o)).collect();
                    let (Some(first), Some(last)) = (offsets.first(), offsets.last()) else {
                        continue;
                    };
                    let report = at(partition, *first, last + 1, offsets.len() as u64);
                    let (before, count) = (all.clone(), checked(&all));
                    lost(&[report]).apply(&mut all);
                    assert!(checked(&all) >= count, "{report:?}");
                    gap[partition as usize] |= (0..OFFSETS).any(|o| {
                        let known = covered(&before, partition, o)
                            || covered(&[report], partition, o);
                        covered(&all, partition, o) && !known
                    });
                    told.extend(offsets.into_iter().map(|o| (partition, o)));
                    since_taken_back.push(report);
                }
                for (p, o) in &told {
                    assert!(covered(&all, *p, *o), "{p}:{o} in {all:?}");
                }
                for p in (0..2).filter(|p| !gap[*p as usize]) {
                    let count: u64 = (all.iter().filter(|u| u.partition == p))
                        .map(|u| u.changes)
                        .sum();
                    let lost = told.iter().filter(|(of, _)| *of == p).count() as u64;
                    assert!(count >= lost, "{lost} lost of {p}: {all:?}");
                }
            }
            // All of it told again, the other way round.
            let once = all.clone();
            for report in since_taken_back.iter().rev() {
                lost(&[*report]).apply(&mut all);
            }
            assert_eq!(all, once);
        }

        /// Where every offset is lost, the count is exact, as long as nothing was joined.
        #[test]
        fn overlapping_losses_count_each_offset_once(
            reports in proptest::collection::vec((0..OFFSETS, 1..60u64), 1..8),
        ) {
            let mut all = Vec::new();
            let mut told = std::collections::BTreeSet::new();
            for (from, len) in reports {
                lost(&[at(0, from, from + len, len)]).apply(&mut all);
                told.extend(from..from + len);
                assert_eq!(checked(&all), told.len() as u64);
            }
        }
    }

    #[test]
    fn the_ranges_are_bounded_and_lose_no_count() {
        let mut all = Vec::new();
        for n in 0..50 {
            lost(&[at(0, n * 10, n * 10 + 5, 5), at(1, n * 10, n * 10 + 1, 1)]).apply(&mut all);
        }
        assert_eq!(all.len(), 2 * MAX_PER_PARTITION);
        let count = |p| -> u64 {
            let of = all.iter().filter(|u| u.partition == p);
            of.map(|u| u.changes).sum()
        };
        assert_eq!((count(0), count(1)), (250, 50));
        // The oldest are joined, the latest are as they were told.
        assert_eq!((all[0].from, all[0].to), (Offset(0), Offset(425)));
        assert_eq!(all[7], at(0, 490, 495, 5));
    }
}
