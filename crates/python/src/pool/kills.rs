//! The kills a pool's changes took (plan 16e W4, W9, PL6): the third counted kill of a change
//! poisons it, and a change whose call a memory kill missed in a used child waits for a fresh
//! child.
//!
//! A change is keyed by the function and its `(position, output_index)` in the pipeline (PL6;
//! one pipeline has one source), so a kill under one function never counts toward another's. The
//! map holds [`MAX_ENTRIES`], oldest dropped first; a walle restart starts it over.

use std::collections::{BTreeMap, HashMap};

use walle_core::{Change, Kill, Position};

/// The most changes the map remembers.
pub const MAX_ENTRIES: usize = 10_000;

/// A change's counted kills poison it at this many.
pub const POISON_AT: u8 = 3;

/// A change of a function: `(function, position, output_index)`.
pub type Key = (usize, Position, u32);

/// `change`'s key under `function`.
pub fn key(function: usize, change: &Change) -> Key {
    (function, change.position.clone(), change.output_index)
}

#[derive(Debug, Clone, Copy)]
struct Entry {
    /// Its counted kills.
    kills: u8,
    /// Its next call waits for a fresh child: a memory kill in a used child missed it (W9).
    fresh: bool,
    /// When it was first recorded, for dropping the oldest.
    seq: u64,
}

/// What a kill of a change's call became.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Retry it ([`walle_core::PythonError::killed`]).
    Retry,
    /// Its third counted kill: fail it, poisoned.
    Poisoned,
}

/// The kill counts, by change.
#[derive(Debug, Default)]
pub struct Kills {
    entries: HashMap<Key, Entry>,
    /// The entries by first record, oldest first.
    order: BTreeMap<u64, Key>,
    next: u64,
}

impl Kills {
    /// Whether `key`'s next call must go to a fresh child.
    pub fn needs_fresh(&self, key: &Key) -> bool {
        self.entries.get(key).is_some_and(|e| e.fresh)
    }

    /// The call of `key` finished (with outputs, or the function failed it): forgotten.
    pub fn complete(&mut self, key: &Key) {
        if let Some(entry) = self.entries.remove(key) {
            self.order.remove(&entry.seq);
        }
    }

    /// The single-change call of `key` was killed for `kill`; `fresh`: the child had served no
    /// call before it. A memory kill counts only in a fresh child, and one in a used child sends
    /// the change's next call to a fresh child (W9). The third counted kill poisons the change,
    /// and forgets it.
    pub fn killed(&mut self, key: &Key, kill: Kill, fresh: bool) -> Verdict {
        let counts = kill != Kill::Memory || fresh;
        let seq = match self.entries.get(key) {
            Some(entry) => entry.seq,
            None => {
                let seq = self.next;
                self.next += 1;
                self.order.insert(seq, key.clone());
                seq
            }
        };
        let entry = self.entries.entry(key.clone()).or_insert(Entry {
            kills: 0,
            fresh: false,
            seq,
        });
        entry.fresh = kill == Kill::Memory && !fresh;
        if counts {
            entry.kills += 1;
        }
        if entry.kills >= POISON_AT {
            self.complete(key);
            return Verdict::Poisoned;
        }
        while self.entries.len() > MAX_ENTRIES {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        Verdict::Retry
    }

    /// How many changes it remembers.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn at(n: u64) -> Key {
        (
            0,
            Position::from_bytes(Bytes::copy_from_slice(&n.to_be_bytes())),
            0,
        )
    }

    #[test]
    fn third_counted_kill_poisons() {
        let mut kills = Kills::default();
        let k = at(1);
        assert_eq!(kills.killed(&k, Kill::Crash, false), Verdict::Retry);
        assert_eq!(kills.killed(&k, Kill::Timeout, false), Verdict::Retry);
        assert_eq!(kills.killed(&k, Kill::Crash, false), Verdict::Poisoned);
        assert!(kills.is_empty(), "a poisoned change is forgotten");
        assert_eq!(kills.killed(&k, Kill::Crash, false), Verdict::Retry);
    }

    #[test]
    fn memory_counts_only_in_a_fresh_child() {
        let mut kills = Kills::default();
        let k = at(1);
        for _ in 0..10 {
            assert_eq!(kills.killed(&k, Kill::Memory, false), Verdict::Retry);
            assert!(kills.needs_fresh(&k));
        }
        assert_eq!(kills.killed(&k, Kill::Memory, true), Verdict::Retry);
        assert!(!kills.needs_fresh(&k), "it had its fresh child");
        assert_eq!(kills.killed(&k, Kill::Memory, true), Verdict::Retry);
        assert_eq!(kills.killed(&k, Kill::Memory, true), Verdict::Poisoned);
    }

    #[test]
    fn completion_forgets_and_the_oldest_is_dropped() {
        let mut kills = Kills::default();
        kills.killed(&at(0), Kill::Crash, false);
        kills.killed(&at(0), Kill::Crash, false);
        kills.complete(&at(0));
        assert_eq!(kills.killed(&at(0), Kill::Crash, false), Verdict::Retry);
        for n in 1..=MAX_ENTRIES as u64 {
            kills.killed(&at(n), Kill::Crash, false);
        }
        assert_eq!(kills.len(), MAX_ENTRIES);
        // At(0) was the oldest: dropped, so its count starts over.
        kills.killed(&at(0), Kill::Crash, false);
        assert_eq!(kills.killed(&at(0), Kill::Crash, false), Verdict::Retry);
        assert_eq!(kills.len(), MAX_ENTRIES);
    }
}
