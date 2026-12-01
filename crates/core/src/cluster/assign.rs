//! Balanced, sticky rendezvous assignment of items (partitions or sources) to members (D5).
//!
//! The coordinator calls [`assign`] to decide which member holds which item. The function is pure
//! and deterministic: the same input gives the same output whatever the order of `members`.

use std::collections::{BTreeMap, BTreeSet};

use super::MemberId;

/// A member that can take items, and the items it may take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub id: MemberId,
    /// A member only gets items it lists: a reader the sources it has configured, a worker
    /// always all partitions of its pipeline.
    pub eligible: BTreeSet<String>,
}

fn score(key: &str, member: MemberId) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(key.as_bytes());
    // A separator keeps `("ab", m)` and `("a", m')` from colliding by concatenation.
    hasher.update(&[0]);
    hasher.update(member.0.as_bytes());
    *hasher.finalize().as_bytes()
}

/// Assign `items` to `members`.
///
/// Rules (D5):
/// - The items balanced are every item at least one member is eligible for: `items` and every
///   member's `eligible` set. Call it `n`, and `m` the number of members.
/// - Each member's quota is `floor(n / m)`, plus one for the first `n mod m` members in
///   descending order of `blake3(scope || member)`.
/// - An item stays with its live holder (`holders`) while the holder is a member, is eligible for
///   it and is under quota.
/// - Any other item goes to the eligible member with room that has the highest
///   `blake3(item || member)` score.
/// - An item that still has no member (all its eligible members are full, which only happens
///   when members are eligible for different items) goes to its highest-scoring eligible member
///   regardless of quota, so it is never stranded while someone can take it.
/// - An item no member is eligible for is absent from the result.
///
/// The result holds the members of `items` only. Since the balancing covers every member's
/// items, not just the caller's, members that list different items (readers configuring
/// different sources) agree on every item, provided they see the same members and the same
/// `holders` (pass the holder of every item any member lists). Members whose views differ (one
/// renewal saw a join the other has not) can disagree until their views match again; the leases
/// arbitrate in the meantime (one `try_acquire` wins).
///
/// Duplicate items are ignored. Candidates with the same member id are merged: their `eligible`
/// sets are unioned. `scope` namespaces the quota ordering
/// (for example a pipeline id or `"readers"`) so that the extra items do not always land on the
/// same member across scopes.
pub fn assign(
    scope: &str,
    items: &[String],
    members: &[Candidate],
    holders: &BTreeMap<String, MemberId>,
) -> BTreeMap<String, MemberId> {
    let mut eligible: BTreeMap<MemberId, BTreeSet<&str>> = BTreeMap::new();
    for m in members {
        eligible
            .entry(m.id)
            .or_default()
            .extend(m.eligible.iter().map(String::as_str));
    }
    let members = eligible;
    let mut result = BTreeMap::new();
    if members.is_empty() {
        return result;
    }
    // Every item some member can take, whoever listed it: the caller's own list then only
    // filters the result, so callers with different lists compute the same balance.
    let all: BTreeSet<&str> = members.values().flatten().copied().collect();

    let mut order: Vec<MemberId> = members.keys().copied().collect();
    order.sort_by_key(|m| std::cmp::Reverse((score(scope, *m), *m)));
    let (base, extra) = (all.len() / order.len(), all.len() % order.len());
    let quota: BTreeMap<MemberId, usize> = order
        .iter()
        .enumerate()
        .map(|(rank, m)| (*m, base + usize::from(rank < extra)))
        .collect();
    let mut load: BTreeMap<MemberId, usize> = order.iter().map(|m| (*m, 0)).collect();
    let mut placed: BTreeMap<&str, MemberId> = BTreeMap::new();

    // Sticky pass: a live, eligible holder under quota keeps its item.
    for item in &all {
        let Some(holder) = holders.get(*item) else {
            continue;
        };
        let Some(eligible) = members.get(holder) else {
            continue;
        };
        let used = load.entry(*holder).or_default();
        if eligible.contains(item) && *used < quota[holder] {
            *used += 1;
            placed.insert(item, *holder);
        }
    }

    // Rendezvous pass for the rest.
    for item in &all {
        if placed.contains_key(item) {
            continue;
        }
        let best = members
            .iter()
            .filter(|(id, eligible)| eligible.contains(item) && load[*id] < quota[*id])
            .map(|(id, _)| *id)
            .max_by_key(|id| (score(item, *id), *id));
        if let Some(winner) = best {
            *load.entry(winner).or_default() += 1;
            placed.insert(item, winner);
        }
    }

    // Overflow pass: the eligible members of what is left are all full (partial eligibility
    // only); the highest-scoring one takes it anyway rather than leaving it unread.
    for item in &all {
        if placed.contains_key(item) {
            continue;
        }
        let best = members
            .iter()
            .filter(|(_, eligible)| eligible.contains(item))
            .map(|(id, _)| *id)
            .max_by_key(|id| (score(item, *id), *id));
        if let Some(winner) = best {
            placed.insert(item, winner);
        }
    }

    for item in items {
        if let Some(member) = placed.get(item.as_str()) {
            result.insert(item.clone(), *member);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn mid(n: u128) -> MemberId {
        MemberId(uuid::Uuid::from_u128(n + 1))
    }

    fn items(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("item-{i:03}")).collect()
    }

    fn all_eligible(ids: &[u128], items: &[String]) -> Vec<Candidate> {
        ids.iter()
            .map(|&i| Candidate {
                id: mid(i),
                eligible: items.iter().cloned().collect(),
            })
            .collect()
    }

    fn counts(result: &BTreeMap<String, MemberId>, members: &[Candidate]) -> Vec<usize> {
        members
            .iter()
            .map(|m| result.values().filter(|v| **v == m.id).count())
            .collect()
    }

    #[test]
    fn one_member_gets_everything() {
        let it = items(7);
        let members = all_eligible(&[0], &it);
        let r = assign("s", &it, &members, &BTreeMap::new());
        assert_eq!(r.len(), 7);
        assert!(r.values().all(|v| *v == mid(0)));
    }

    #[test]
    fn sixteen_over_three_is_six_five_five() {
        let it = items(16);
        let members = all_eligible(&[0, 1, 2], &it);
        let r = assign("s", &it, &members, &BTreeMap::new());
        let mut c = counts(&r, &members);
        c.sort_unstable();
        assert_eq!(c, vec![5, 5, 6]);
    }

    #[test]
    fn more_members_than_items_leaves_some_empty() {
        let it = items(2);
        let members = all_eligible(&[0, 1, 2, 3, 4], &it);
        let r = assign("s", &it, &members, &BTreeMap::new());
        let mut c = counts(&r, &members);
        c.sort_unstable();
        assert_eq!(c, vec![0, 0, 0, 1, 1]);
    }

    #[test]
    fn ineligible_member_gets_nothing() {
        let it = items(6);
        let mut members = all_eligible(&[0, 1], &it);
        members[1].eligible.clear();
        let r = assign("s", &it, &members, &BTreeMap::new());
        assert!(r.values().all(|v| *v != mid(1)));
        // Member 0's quota is 3, but it is the only member eligible for the rest: it takes them
        // all rather than leave any unassigned.
        assert_eq!(r.len(), 6);
    }

    #[test]
    fn sticky_holder_keeps_items_within_quota() {
        let it = items(6);
        let members = all_eligible(&[0, 1, 2], &it);
        // Member 0 holds 2 items, which is within its quota of 2.
        let holders: BTreeMap<String, MemberId> =
            it.iter().take(2).map(|i| (i.clone(), mid(0))).collect();
        let r = assign("s", &it, &members, &holders);
        for i in it.iter().take(2) {
            assert_eq!(r[i], mid(0));
        }
        assert_eq!(r.len(), 6);
    }

    #[test]
    fn over_quota_holder_keeps_exactly_its_quota() {
        let it = items(6);
        let members = all_eligible(&[0, 1, 2], &it);
        let holders: BTreeMap<String, MemberId> =
            it.iter().take(4).map(|i| (i.clone(), mid(0))).collect();
        let r = assign("s", &it, &members, &holders);
        assert_eq!(r.len(), 6);
        let kept: Vec<&String> = it.iter().filter(|i| r[*i] == mid(0)).collect();
        assert_eq!(kept.len(), 2);
        // The first two held items, in item order, are the ones kept.
        assert_eq!(kept, vec![&it[0], &it[1]]);
        assert_eq!(r, assign("s", &it, &members, &holders));
    }

    #[test]
    fn ineligible_holder_loses_the_item() {
        let it = items(4);
        let mut members = all_eligible(&[0, 1], &it);
        members[0].eligible.remove(&it[0]);
        let holders: BTreeMap<String, MemberId> = [(it[0].clone(), mid(0))].into();
        let r = assign("s", &it, &members, &holders);
        assert_eq!(r[&it[0]], mid(1));
    }

    #[test]
    fn duplicate_member_ids_union_their_eligibility() {
        let it = items(4);
        let a = Candidate {
            id: mid(0),
            eligible: it[..2].iter().cloned().collect(),
        };
        let b = Candidate {
            id: mid(0),
            eligible: it[2..].iter().cloned().collect(),
        };
        let r = assign("s", &it, &[a.clone(), b.clone()], &BTreeMap::new());
        assert_eq!(r.len(), 4);
        assert_eq!(r, assign("s", &it, &[b, a], &BTreeMap::new()));
    }

    #[test]
    fn the_only_eligible_member_takes_an_item_beyond_its_quota() {
        // A lists s1, B lists s1 and s2: whoever wins s1, s2 must still go to B.
        let it = vec!["s1".to_string(), "s2".to_string()];
        for x in 0..20u128 {
            for y in 0..20u128 {
                if x == y {
                    continue;
                }
                let a = Candidate {
                    id: mid(x),
                    eligible: ["s1".to_string()].into(),
                };
                let b = Candidate {
                    id: mid(y),
                    eligible: it.iter().cloned().collect(),
                };
                let r = assign("readers", &it, &[a, b], &BTreeMap::new());
                assert_eq!(r.len(), 2, "pair ({x}, {y}) stranded an item: {r:?}");
                assert_eq!(r["s2"], mid(y));
            }
        }
    }

    fn ids_strategy() -> impl Strategy<Value = Vec<u128>> {
        proptest::collection::btree_set(0u128..64, 1..9).prop_map(|s| s.into_iter().collect())
    }

    /// Members whose eligibility is a pseudo-random subset of `it` picked by `mask`.
    fn masked(ids: &[u128], it: &[String], mask: u64) -> Vec<Candidate> {
        ids.iter()
            .enumerate()
            .map(|(mi, &id)| Candidate {
                id: mid(id),
                eligible: it
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| (mask >> ((i * 7 + mi * 13) % 64)) & 1 == 1)
                    .map(|(_, k)| k.clone())
                    .collect(),
            })
            .collect()
    }

    fn some_holders(ids: &[u128], it: &[String], seed: u64) -> BTreeMap<String, MemberId> {
        it.iter()
            .enumerate()
            .filter(|(i, _)| !(*i as u64 ^ seed).is_multiple_of(4))
            .map(|(i, k)| (k.clone(), mid(ids[i % ids.len()])))
            .collect()
    }

    proptest! {
        #[test]
        fn balanced(n in 0usize..60, ids in ids_strategy()) {
            let it = items(n);
            let members = all_eligible(&ids, &it);
            let r = assign("scope", &it, &members, &BTreeMap::new());
            prop_assert_eq!(r.len(), n);
            let c = counts(&r, &members);
            prop_assert!(c.iter().max().unwrap() - c.iter().min().unwrap() <= 1);
        }

        #[test]
        fn deterministic_under_member_permutation(
            n in 0usize..40,
            ids in ids_strategy(),
            seed in any::<u64>(),
        ) {
            let it = items(n);
            let members = all_eligible(&ids, &it);
            let holders: BTreeMap<String, MemberId> = it
                .iter()
                .enumerate()
                .filter(|(i, _)| (*i as u64 ^ seed).is_multiple_of(3))
                .map(|(i, k)| (k.clone(), mid(ids[i % ids.len()])))
                .collect();
            let base = assign("scope", &it, &members, &holders);
            let mut rotated = members.clone();
            rotated.rotate_left((seed as usize) % members.len());
            rotated.reverse();
            prop_assert_eq!(base, assign("scope", &it, &rotated, &holders));
        }

        #[test]
        fn stale_holders_are_ignored(n in 0usize..40, ids in ids_strategy(), seed in any::<u64>()) {
            let it = items(n);
            let members = all_eligible(&ids, &it);
            let live: BTreeMap<String, MemberId> = it
                .iter()
                .enumerate()
                .filter(|(i, _)| (*i as u64 ^ seed).is_multiple_of(2))
                .map(|(i, k)| (k.clone(), mid(ids[i % ids.len()])))
                .collect();
            let mut with_stale = live.clone();
            for (i, k) in it.iter().enumerate() {
                if !live.contains_key(k) && i % 2 == 0 {
                    with_stale.insert(k.clone(), mid(1000 + i as u128));
                }
            }
            prop_assert_eq!(
                assign("scope", &it, &members, &live),
                assign("scope", &it, &members, &with_stale)
            );
        }

        #[test]
        fn partial_eligibility_is_deterministic_and_over_quota_only_when_needed(
            n in 0usize..40,
            ids in ids_strategy(),
            mask in any::<u64>(),
            seed in any::<u64>(),
        ) {
            let it = items(n);
            let members = masked(&ids, &it, mask);
            let holders = some_holders(&ids, &it, seed);
            let base = assign("scope", &it, &members, &holders);
            let mut shuffled = members.clone();
            shuffled.rotate_left((seed as usize) % members.len());
            shuffled.reverse();
            prop_assert_eq!(&base, &assign("scope", &it, &shuffled, &holders));

            for (k, v) in &base {
                let m = members.iter().find(|m| m.id == *v).unwrap();
                prop_assert!(m.eligible.contains(k));
            }
            // Quotas are over the items someone can take. A member only goes past its quota by
            // taking an item whose every eligible member is at least at the floor (all full).
            let assignable = it
                .iter()
                .filter(|k| members.iter().any(|m| m.eligible.contains(*k)))
                .count();
            let floor = assignable / ids.len();
            let count = |id: MemberId| base.values().filter(|v| **v == id).count();
            for m in &members {
                if count(m.id) <= floor + 1 {
                    continue;
                }
                let forced = base.iter().filter(|(_, v)| **v == m.id).any(|(k, _)| {
                    members
                        .iter()
                        .filter(|o| o.eligible.contains(k))
                        .all(|o| count(o.id) >= floor)
                });
                prop_assert!(forced, "{:?} is over quota without need", m.id);
            }
        }

        #[test]
        fn every_item_with_an_eligible_member_gets_one(
            n in 0usize..40,
            ids in ids_strategy(),
            mask in any::<u64>(),
            seed in any::<u64>(),
        ) {
            let it = items(n);
            let members = masked(&ids, &it, mask);
            let holders = some_holders(&ids, &it, seed);
            let r = assign("scope", &it, &members, &holders);
            for k in &it {
                let eligible: Vec<MemberId> = members
                    .iter()
                    .filter(|m| m.eligible.contains(k))
                    .map(|m| m.id)
                    .collect();
                match r.get(k) {
                    Some(v) => prop_assert!(eligible.contains(v)),
                    None => prop_assert!(eligible.is_empty(), "{} stranded", k),
                }
            }
        }

        #[test]
        fn callers_listing_different_items_agree_on_shared_ones(
            n in 0usize..40,
            ids in ids_strategy(),
            mask in any::<u64>(),
            seed in any::<u64>(),
            caller in any::<prop::sample::Index>(),
        ) {
            // Each member calls with its own items (its membership's list); the others' lists
            // come in through `members`. Same view, same holders: same answer on shared items.
            let it = items(n);
            let members = masked(&ids, &it, mask);
            let holders = some_holders(&ids, &it, seed);
            let own: Vec<String> = members[caller.index(members.len())]
                .eligible
                .iter()
                .cloned()
                .collect();
            let everything = assign("scope", &it, &members, &holders);
            let mine = assign("scope", &own, &members, &holders);
            for k in &own {
                prop_assert_eq!(mine.get(k), everything.get(k));
            }
            prop_assert!(mine.keys().all(|k| own.contains(k)));
        }

        #[test]
        fn join_moves_at_most_quota(n in 0usize..60, ids in ids_strategy(), extra in 64u128..128) {
            let it = items(n);
            let members = all_eligible(&ids, &it);
            let before = assign("scope", &it, &members, &BTreeMap::new());
            let mut ids2 = ids.clone();
            ids2.push(extra);
            let members2 = all_eligible(&ids2, &it);
            let after = assign("scope", &it, &members2, &before);
            let moved = it.iter().filter(|i| before.get(*i) != after.get(*i)).count();
            prop_assert!(moved <= n.div_ceil(ids2.len()));
        }

        #[test]
        fn leave_moves_only_the_leavers_items(
            n in 0usize..60,
            ids in proptest::collection::btree_set(0u128..64, 2..9)
                .prop_map(|s| s.into_iter().collect::<Vec<_>>()),
            leaver in any::<prop::sample::Index>(),
        ) {
            let it = items(n);
            let members = all_eligible(&ids, &it);
            let before = assign("scope", &it, &members, &BTreeMap::new());
            let gone = mid(ids[leaver.index(ids.len())]);
            let rest: Vec<Candidate> = members.into_iter().filter(|m| m.id != gone).collect();
            let after = assign("scope", &it, &rest, &before);
            prop_assert_eq!(after.len(), n);
            for i in &it {
                if before[i] != gone {
                    prop_assert_eq!(after[i], before[i]);
                }
            }
        }
    }
}
