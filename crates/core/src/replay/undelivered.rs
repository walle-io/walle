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
//! again, or late, is merged into what it overlaps ([`LossReport::apply`]). Storing a report twice
//! is storing it once.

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

fn add(undelivered: &mut Vec<Undelivered>, mut lost: Undelivered) {
    // What it overlaps is the same loss, told again or by the run that was replaced. Neither
    // count is certain, so the larger one stands.
    let mut same = 0;
    undelivered.retain(|u| {
        let overlaps = u.overlaps(&lost);
        if overlaps {
            same += u.changes;
        }
        !overlaps
    });
    lost.changes = lost.changes.max(same);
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
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].changes, 8);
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
