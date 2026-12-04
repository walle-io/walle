//! Behaviour every `ParkingStore` must have. Call `run_all` from a backend's tests.
//!
//! Each check takes `make`, which must return an empty, fully isolated store (for a database
//! backend: a fresh database or schema), not merely one used under pipeline names no other check
//! uses. Checks assert on ids, tombstone order and store-wide state that only a fresh store makes
//! deterministic.
//!
//! The owner-fencing checks (`run_fenced`) take a `make` that returns a log and a parking store
//! sharing one system DB (the parking store sees the epochs the log records), the log with at
//! least two partitions.

use std::sync::Arc;

use bytes::Bytes;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset};
use walle_core::parking::{
    Blocking, ErrorInfo, ErrorKind, NewParked, OwnerFence, ParkError, Parked, ParkedFilter,
    ParkedId, ParkedStats, ParkedStatus, ParkedUsage, ParkingStore, PendingRedelivery, Tombstone,
    change_bytes,
};

use crate::change;

const P: &str = "pipe-a";
const Q: &str = "pipe-b";
/// An id no store ever assigns (ids are positive).
const MISSING: ParkedId = -1;

fn key(k: &str) -> Bytes {
    Bytes::copy_from_slice(k.as_bytes())
}

fn retrying(partition: u32, offset: u64, k: &str) -> NewParked {
    NewParked {
        partition,
        log_offset: Offset(offset),
        group_key: key(k),
        change: change("src", 1000 + offset, offset as i64),
        status: ParkedStatus::Retrying,
        attempts: 1,
        next_attempt_at: None,
        last_error: Some("sink unavailable".into()),
        error_info: ErrorInfo {
            kind: ErrorKind::Retryable,
            status: None,
        },
    }
}

fn dead(partition: u32, offset: u64, k: &str) -> NewParked {
    NewParked {
        status: ParkedStatus::Dead,
        ..retrying(partition, offset, k)
    }
}

fn scheduled(partition: u32, offset: u64, k: &str, at: i64) -> NewParked {
    NewParked {
        next_attempt_at: Some(at),
        ..retrying(partition, offset, k)
    }
}

fn all() -> ParkedFilter {
    ParkedFilter {
        status: None,
        partition: None,
        after: None,
        limit: usize::MAX,
    }
}

async fn list_all<S: ParkingStore>(store: &S, pipeline: &str) -> Vec<Parked> {
    store.list(pipeline, all()).await.unwrap()
}

/// The stored entry of `pipeline` at `(partition, offset)`.
async fn find<S: ParkingStore>(store: &S, pipeline: &str, partition: u32, offset: u64) -> Parked {
    list_all(store, pipeline)
        .await
        .into_iter()
        .find(|e| e.partition == partition && e.log_offset == Offset(offset))
        .unwrap_or_else(|| panic!("no entry at {pipeline}/{partition}/{offset}"))
}

fn offsets(entries: &[Parked]) -> Vec<u64> {
    entries.iter().map(|e| e.log_offset.0).collect()
}

/// The offsets of each due run.
fn runs(due: &[Vec<Parked>]) -> Vec<Vec<u64>> {
    due.iter().map(|run| offsets(run)).collect()
}

/// `due` with room for every key and the whole of every run.
async fn due_all<S: ParkingStore>(
    store: &S,
    pipeline: &str,
    partition: u32,
    now: i64,
    blocking: Blocking,
) -> Vec<Vec<u64>> {
    runs(
        &store
            .due(pipeline, partition, now, blocking, 100, 100, usize::MAX)
            .await
            .unwrap(),
    )
}

/// `(partition, log_offset, group_key, reason, at)` of each tombstone, sorted.
fn tombstone_summary(ts: &[Tombstone]) -> Vec<(u32, u64, Bytes, String, i64)> {
    let mut v: Vec<_> = ts
        .iter()
        .map(|t| {
            (
                t.partition,
                t.log_offset.0,
                t.group_key.clone(),
                t.reason.clone(),
                t.at,
            )
        })
        .collect();
    v.sort();
    v
}

pub async fn park_is_idempotent_on_offset<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let first = retrying(0, 5, "a");
    store.park(P, vec![first.clone()], 100, None).await.unwrap();

    let stored = list_all(&store, P).await;
    assert_eq!(stored.len(), 1);
    let e = &stored[0];
    assert!(e.id > 0);
    assert_eq!(e.pipeline, P);
    assert_eq!(e.partition, 0);
    assert_eq!(e.log_offset, Offset(5));
    assert_eq!(e.group_key, key("a"));
    assert_eq!(e.change, first.change);
    assert_eq!(e.status, ParkedStatus::Retrying);
    assert_eq!(e.attempts, 1);
    assert_eq!(e.next_attempt_at, None);
    assert_eq!(e.last_error.as_deref(), Some("sink unavailable"));
    assert_eq!(e.created_at, 100);
    assert_eq!(e.dead_since, None);
    assert_eq!(e.bytes, change_bytes(&first.change));

    // Re-parking the same (pipeline, partition, offset) changes nothing, even with other fields.
    let again = NewParked {
        status: ParkedStatus::Dead,
        attempts: 9,
        last_error: Some("other".into()),
        ..first.clone()
    };
    store
        .park(P, vec![again.clone(), again], 200, None)
        .await
        .unwrap();
    assert_eq!(list_all(&store, P).await, stored);

    // Duplicates within one batch store the first only.
    let dup = NewParked {
        attempts: 7,
        ..retrying(0, 6, "a")
    };
    store
        .park(P, vec![retrying(0, 6, "a"), dup], 300, None)
        .await
        .unwrap();
    let stored = list_all(&store, P).await;
    assert_eq!(offsets(&stored), vec![5, 6]);
    assert_eq!(stored[1].attempts, 1);
    assert!(stored[0].id < stored[1].id);

    // `list` honours its limit.
    let one = ParkedFilter { limit: 1, ..all() };
    assert_eq!(offsets(&store.list(P, one).await.unwrap()), vec![5]);
}

pub async fn blocked_keys_reflects_retrying_entries<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let (a, b, c) = (key("a"), key("b"), key("c"));
    store
        .park(P, vec![retrying(0, 1, "c"), retrying(0, 2, "a")], 0, None)
        .await
        .unwrap();
    for blocking in [Blocking::DeadBlocks, Blocking::DeadSkips] {
        let got = store
            .blocked_keys(P, 0, &[a.clone(), b.clone(), c.clone()], blocking)
            .await
            .unwrap();
        assert_eq!(got, vec![a.clone(), c.clone()], "{blocking:?}");
        let got = store
            .blocked_keys(P, 0, &[c.clone(), b.clone(), a.clone()], blocking)
            .await
            .unwrap();
        assert_eq!(got, vec![c.clone(), a.clone()], "{blocking:?}");
        assert!(
            store
                .blocked_keys(P, 0, &[], blocking)
                .await
                .unwrap()
                .is_empty()
        );
    }

    let a_id = find(&store, P, 0, 2).await.id;
    store.delivered(a_id, None).await.unwrap();
    let got = store
        .blocked_keys(P, 0, &[a.clone(), c.clone()], Blocking::DeadBlocks)
        .await
        .unwrap();
    assert_eq!(got, vec![c]);
}

pub async fn dead_blocks_under_deadblocks_only<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let a = key("a");
    store
        .park(P, vec![dead(0, 5, "a"), retrying(0, 7, "a")], 0, None)
        .await
        .unwrap();

    // The key is blocked either way: by the dead head, or by the retrying entry behind it.
    for blocking in [Blocking::DeadBlocks, Blocking::DeadSkips] {
        let got = store
            .blocked_keys(P, 0, std::slice::from_ref(&a), blocking)
            .await
            .unwrap();
        assert_eq!(got, vec![a.clone()], "{blocking:?}");
    }
    // Under DeadBlocks the dead entry is the head, so nothing is due.
    assert!(
        due_all(&store, P, 0, 0, Blocking::DeadBlocks)
            .await
            .is_empty()
    );
    // Under DeadSkips the retrying entry is the head.
    let due = store
        .due(P, 0, 0, Blocking::DeadSkips, 10, 10, usize::MAX)
        .await
        .unwrap();
    assert_eq!(runs(&due), vec![vec![7]]);

    // With only the dead entry left, the key is blocked under DeadBlocks only.
    store.delivered(due[0][0].id, None).await.unwrap();
    let got = store
        .blocked_keys(P, 0, std::slice::from_ref(&a), Blocking::DeadBlocks)
        .await
        .unwrap();
    assert_eq!(got, vec![a.clone()]);
    let got = store
        .blocked_keys(P, 0, std::slice::from_ref(&a), Blocking::DeadSkips)
        .await
        .unwrap();
    assert!(got.is_empty());
    assert!(
        due_all(&store, P, 0, 0, Blocking::DeadSkips)
            .await
            .is_empty()
    );

    // `list` filters by status.
    let only = |status| ParkedFilter {
        status: Some(status),
        ..all()
    };
    assert_eq!(
        offsets(&store.list(P, only(ParkedStatus::Dead)).await.unwrap()),
        vec![5]
    );
    assert!(
        store
            .list(P, only(ParkedStatus::Retrying))
            .await
            .unwrap()
            .is_empty()
    );
}

/// Each key's run starts at its head and holds the key's consecutive due entries in offset order;
/// keys come in head-offset order.
pub async fn due_returns_runs_in_head_order<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(
            P,
            vec![
                retrying(0, 7, "k"),
                retrying(0, 6, "l"),
                retrying(0, 5, "k"),
                retrying(0, 9, "k"),
            ],
            0,
            None,
        )
        .await
        .unwrap();
    for blocking in [Blocking::DeadBlocks, Blocking::DeadSkips] {
        let due = store
            .due(P, 0, 0, blocking, 10, 10, usize::MAX)
            .await
            .unwrap();
        assert_eq!(runs(&due), vec![vec![5, 7, 9], vec![6]], "{blocking:?}");
        assert!(due[0].iter().all(|e| e.group_key == key("k")));
        assert_eq!(due[1][0].group_key, key("l"));
        let due = store
            .due(P, 0, 0, blocking, 1, 10, usize::MAX)
            .await
            .unwrap();
        assert_eq!(runs(&due), vec![vec![5, 7, 9]], "{blocking:?}");
    }

    let five = find(&store, P, 0, 5).await.id;
    store.delivered(five, None).await.unwrap();
    assert_eq!(
        due_all(&store, P, 0, 0, Blocking::DeadBlocks).await,
        vec![vec![6], vec![7, 9]]
    );
}

/// A run stops before the first entry that is dead or not yet due: then only the head is due.
pub async fn due_run_stops_at_dead_or_not_due<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(
            P,
            vec![
                // k: the second entry is not due until 1000.
                retrying(0, 1, "k"),
                scheduled(0, 2, "k", 1000),
                retrying(0, 3, "k"),
                // j: the second entry is dead.
                retrying(0, 10, "j"),
                dead(0, 11, "j"),
                retrying(0, 12, "j"),
                // m: three consecutive due entries.
                retrying(0, 20, "m"),
                scheduled(0, 21, "m", 0),
                retrying(0, 22, "m"),
            ],
            0,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        due_all(&store, P, 0, 0, Blocking::DeadBlocks).await,
        vec![vec![1], vec![10], vec![20, 21, 22]]
    );
    // Under DeadSkips dead entries do not count, so j's run goes past its dead entry.
    assert_eq!(
        due_all(&store, P, 0, 0, Blocking::DeadSkips).await,
        vec![vec![1], vec![10, 12], vec![20, 21, 22]]
    );
    assert_eq!(
        due_all(&store, P, 0, 1000, Blocking::DeadBlocks).await,
        vec![vec![1, 2, 3], vec![10], vec![20, 21, 22]]
    );
}

/// `run_len` caps each run; the run is the key's first entries, not any due ones.
pub async fn due_run_len_caps_each_run<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(
            P,
            vec![
                retrying(0, 1, "k"),
                retrying(0, 2, "k"),
                retrying(0, 3, "k"),
                retrying(0, 4, "l"),
                retrying(0, 5, "l"),
            ],
            0,
            None,
        )
        .await
        .unwrap();
    for blocking in [Blocking::DeadBlocks, Blocking::DeadSkips] {
        let due = store
            .due(P, 0, 0, blocking, 10, 2, usize::MAX)
            .await
            .unwrap();
        assert_eq!(runs(&due), vec![vec![1, 2], vec![4, 5]], "{blocking:?}");
        let due = store
            .due(P, 0, 0, blocking, 10, 1, usize::MAX)
            .await
            .unwrap();
        assert_eq!(runs(&due), vec![vec![1], vec![4]], "{blocking:?}");
        assert!(
            store
                .due(P, 0, 0, blocking, 10, 0, usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .due(P, 0, 0, blocking, 0, 10, usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

pub async fn due_respects_next_attempt_at<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(
            P,
            vec![
                scheduled(0, 1, "a", 1000),
                retrying(0, 2, "b"),
                scheduled(0, 3, "c", 500),
                // Key d: the head is not due, so the due entry behind it is not returned.
                scheduled(0, 4, "d", 1000),
                retrying(0, 5, "d"),
            ],
            0,
            None,
        )
        .await
        .unwrap();
    let at = async |now| due_all(&store, P, 0, now, Blocking::DeadBlocks).await;
    assert_eq!(at(0).await, vec![vec![2]]);
    assert_eq!(at(499).await, vec![vec![2]]);
    assert_eq!(at(500).await, vec![vec![2], vec![3]]);
    assert_eq!(at(999).await, vec![vec![2], vec![3]]);
    assert_eq!(at(1000).await, vec![vec![1], vec![2], vec![3], vec![4, 5]]);
}

pub async fn failed_updates_attempts_and_schedule<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(P, vec![retrying(0, 1, "a")], 10, None)
        .await
        .unwrap();
    let before = find(&store, P, 0, 1).await;

    store
        .failed(
            before.id,
            ParkedStatus::Retrying,
            2,
            Some(2000),
            "boom".into(),
            ErrorInfo {
                kind: ErrorKind::Retryable,
                status: Some(503),
            },
            20,
            None,
        )
        .await
        .unwrap();
    let after = find(&store, P, 0, 1).await;
    assert_eq!(
        after,
        Parked {
            attempts: 2,
            next_attempt_at: Some(2000),
            last_error: Some("boom".into()),
            error_info: ErrorInfo {
                kind: ErrorKind::Retryable,
                status: Some(503),
            },
            ..before.clone()
        }
    );
    assert!(
        due_all(&store, P, 0, 1999, Blocking::DeadBlocks)
            .await
            .is_empty()
    );
    assert_eq!(
        due_all(&store, P, 0, 2000, Blocking::DeadBlocks).await,
        vec![vec![1]]
    );

    store
        .failed(
            before.id,
            ParkedStatus::Dead,
            3,
            None,
            "fatal".into(),
            ErrorInfo {
                kind: ErrorKind::Fatal,
                status: Some(400),
            },
            30,
            None,
        )
        .await
        .unwrap();
    let after = find(&store, P, 0, 1).await;
    assert_eq!(
        after,
        Parked {
            status: ParkedStatus::Dead,
            attempts: 3,
            next_attempt_at: None,
            last_error: Some("fatal".into()),
            error_info: ErrorInfo {
                kind: ErrorKind::Fatal,
                status: Some(400),
            },
            dead_since: Some(30),
            ..before.clone()
        }
    );

    let missing: ParkedId = MISSING;
    assert!(matches!(
        store
            .failed(missing, ParkedStatus::Dead, 1, None, "x".into(), ErrorInfo::default(), 0, None)
            .await,
        Err(ParkError::NotFound(id)) if id == missing
    ));
    store.delivered(before.id, None).await.unwrap();
    assert!(matches!(
        store.delivered(before.id, None).await,
        Err(ParkError::NotFound(id)) if id == before.id
    ));
}

pub async fn usage_counts_messages_and_bytes<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    assert_eq!(store.usage(P).await.unwrap(), ParkedUsage::default());

    let (r, d) = (retrying(0, 1, "a"), dead(1, 22, "b"));
    let (rb, db) = (change_bytes(&r.change), change_bytes(&d.change));
    store.park(P, vec![r, d], 0, None).await.unwrap();
    assert_eq!(
        store.usage(P).await.unwrap(),
        ParkedUsage {
            messages: 2,
            bytes: rb + db
        }
    );

    let id = find(&store, P, 0, 1).await.id;
    store.delivered(id, None).await.unwrap();
    assert_eq!(
        store.usage(P).await.unwrap(),
        ParkedUsage {
            messages: 1,
            bytes: db
        }
    );
}

pub async fn stats_split_by_status<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    assert_eq!(store.stats(P).await.unwrap(), ParkedStats::default());

    let (r0, r1, d) = (retrying(0, 1, "a"), retrying(1, 2, "b"), dead(2, 33, "c"));
    let (r0b, r1b, db) = (
        change_bytes(&r0.change),
        change_bytes(&r1.change),
        change_bytes(&d.change),
    );
    store.park(P, vec![r0, r1, d], 0, None).await.unwrap();
    store
        .park(Q, vec![retrying(0, 4, "z")], 0, None)
        .await
        .unwrap();
    assert_eq!(
        store.stats(P).await.unwrap(),
        ParkedStats {
            retrying: ParkedUsage {
                messages: 2,
                bytes: r0b + r1b
            },
            dead: ParkedUsage {
                messages: 1,
                bytes: db
            },
        }
    );
    assert_eq!(store.stats(Q).await.unwrap().dead, ParkedUsage::default());

    // Failing an entry past its retries moves it between the two counts.
    let id = find(&store, P, 1, 2).await.id;
    store
        .failed(
            id,
            ParkedStatus::Dead,
            5,
            None,
            "boom".into(),
            ErrorInfo::default(),
            10,
            None,
        )
        .await
        .unwrap();
    let stats = store.stats(P).await.unwrap();
    assert_eq!((stats.retrying.messages, stats.dead.messages), (1, 2));
    assert_eq!(
        stats.retrying.bytes + stats.dead.bytes,
        store.usage(P).await.unwrap().bytes
    );
}

pub async fn purge_oldest_tombstones_and_fits_limits<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    // Parked in this order, so ids ascend with it; offsets deliberately do not.
    store
        .park(P, vec![retrying(0, 40, "a")], 0, None)
        .await
        .unwrap();
    store
        .park(P, vec![dead(1, 10, "b")], 0, None)
        .await
        .unwrap();
    store
        .park(P, vec![retrying(0, 30, "c")], 0, None)
        .await
        .unwrap();
    store
        .park(P, vec![dead(0, 20, "d")], 0, None)
        .await
        .unwrap();

    // Within limits: nothing happens.
    assert_eq!(
        store
            .purge_oldest(P, 4, u64::MAX, "discarded_old", 1)
            .await
            .unwrap(),
        0
    );
    assert!(store.tombstones(P, 10).await.unwrap().is_empty());

    // Message limit: the two oldest go, whatever their status.
    assert_eq!(
        store
            .purge_oldest(P, 2, u64::MAX, "discarded_old", 50)
            .await
            .unwrap(),
        2
    );
    let left = list_all(&store, P).await;
    assert_eq!(offsets(&left), vec![30, 20]);
    assert_eq!(
        tombstone_summary(&store.tombstones(P, 10).await.unwrap()),
        vec![
            (0, 40, key("a"), "discarded_old".into(), 50),
            (1, 10, key("b"), "discarded_old".into(), 50),
        ]
    );
    assert!(
        store
            .tombstones(P, 10)
            .await
            .unwrap()
            .iter()
            .all(|t| t.pipeline == P)
    );

    // Byte limit: exactly the newest entry's size fits, so only the older one goes.
    let max_bytes = left[1].bytes;
    assert_eq!(
        store
            .purge_oldest(P, u64::MAX, max_bytes, "full", 60)
            .await
            .unwrap(),
        1
    );
    assert_eq!(offsets(&list_all(&store, P).await), vec![20]);
    assert_eq!(
        store.usage(P).await.unwrap(),
        ParkedUsage {
            messages: 1,
            bytes: max_bytes
        }
    );
    assert_eq!(store.tombstones(P, 10).await.unwrap().len(), 3);

    // Zero limits empty the store.
    assert_eq!(store.purge_oldest(P, 0, 0, "full", 70).await.unwrap(), 1);
    assert!(list_all(&store, P).await.is_empty());
    assert_eq!(store.tombstones(P, 10).await.unwrap().len(), 4);
}

pub async fn expire_dead_only_touches_old_dead<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(P, vec![dead(0, 1, "a"), retrying(0, 3, "c")], 100, None)
        .await
        .unwrap();
    store
        .park(P, vec![dead(1, 2, "b")], 300, None)
        .await
        .unwrap();

    assert_eq!(store.expire_dead(P, 100, 1000).await.unwrap(), 0);
    assert_eq!(store.expire_dead(P, 200, 1000).await.unwrap(), 1);
    let mut left = offsets(&list_all(&store, P).await);
    left.sort();
    assert_eq!(left, vec![2, 3]);
    let ts = store.tombstones(P, 10).await.unwrap();
    assert_eq!(
        ts,
        vec![Tombstone {
            pipeline: P.into(),
            partition: 0,
            log_offset: Offset(1),
            group_key: key("a"),
            reason: "expired".into(),
            at: 1000,
        }]
    );

    // `dead_since < before` is strict; retrying entries never expire.
    assert_eq!(store.expire_dead(P, 300, 1000).await.unwrap(), 0);
    assert_eq!(store.expire_dead(P, i64::MAX, 2000).await.unwrap(), 1);
    assert_eq!(offsets(&list_all(&store, P).await), vec![3]);
}

/// `expire_dead` measures age from when an entry became dead, not from when it was parked.
pub async fn expire_dead_counts_from_death_not_park<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(P, vec![retrying(0, 1, "a"), dead(0, 2, "b")], 100, None)
        .await
        .unwrap();
    assert_eq!(find(&store, P, 0, 2).await.dead_since, Some(100));
    // a was parked at 100 and dies at 5000.
    let a = find(&store, P, 0, 1).await.id;
    store
        .failed(
            a,
            ParkedStatus::Dead,
            2,
            None,
            "fatal".into(),
            ErrorInfo::default(),
            5000,
            None,
        )
        .await
        .unwrap();
    assert_eq!(find(&store, P, 0, 1).await.dead_since, Some(5000));
    // Failing an entry that is already dead keeps when it died.
    store
        .failed(
            a,
            ParkedStatus::Dead,
            3,
            None,
            "again".into(),
            ErrorInfo::default(),
            6000,
            None,
        )
        .await
        .unwrap();
    assert_eq!(find(&store, P, 0, 1).await.dead_since, Some(5000));

    assert_eq!(store.expire_dead(P, 1000, 7000).await.unwrap(), 1);
    assert_eq!(offsets(&list_all(&store, P).await), vec![1]);
    assert_eq!(store.expire_dead(P, 5000, 7000).await.unwrap(), 0);

    // Revived, then dead again: the clock restarts.
    assert_eq!(store.retry_now(P, Some(&[a]), 8000).await.unwrap(), 1);
    assert_eq!(find(&store, P, 0, 1).await.dead_since, None);
    assert_eq!(store.expire_dead(P, i64::MAX, 8000).await.unwrap(), 0);
    store
        .failed(
            a,
            ParkedStatus::Retrying,
            1,
            Some(9000),
            "down".into(),
            ErrorInfo::default(),
            8500,
            None,
        )
        .await
        .unwrap();
    assert_eq!(find(&store, P, 0, 1).await.dead_since, None);
    store
        .failed(
            a,
            ParkedStatus::Dead,
            2,
            None,
            "fatal".into(),
            ErrorInfo::default(),
            9000,
            None,
        )
        .await
        .unwrap();
    assert_eq!(store.expire_dead(P, 9000, 9500).await.unwrap(), 0);
    assert_eq!(store.expire_dead(P, 9001, 9500).await.unwrap(), 1);
    assert!(list_all(&store, P).await.is_empty());
}

pub async fn retry_now_revives_dead<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(
            P,
            vec![
                NewParked {
                    attempts: 5,
                    ..dead(0, 1, "a")
                },
                scheduled(0, 2, "b", 9999),
                dead(1, 3, "c"),
            ],
            0,
            None,
        )
        .await
        .unwrap();
    let r_before = find(&store, P, 0, 2).await;

    assert_eq!(find(&store, P, 0, 1).await.dead_since, Some(0));
    assert_eq!(store.retry_now(P, None, 50).await.unwrap(), 2);
    for (partition, offset) in [(0, 1), (1, 3)] {
        let e = find(&store, P, partition, offset).await;
        assert_eq!(e.status, ParkedStatus::Retrying);
        assert_eq!(e.attempts, 0);
        assert_eq!(e.next_attempt_at, Some(50));
        assert_eq!(e.dead_since, None);
    }
    assert_eq!(find(&store, P, 0, 2).await, r_before);
    assert_eq!(
        due_all(&store, P, 0, 50, Blocking::DeadBlocks).await,
        vec![vec![1]]
    );

    // Explicit ids: any status, unknown ids ignored.
    let a = find(&store, P, 0, 1).await.id;
    store
        .failed(
            a,
            ParkedStatus::Dead,
            7,
            None,
            "again".into(),
            ErrorInfo::default(),
            55,
            None,
        )
        .await
        .unwrap();
    let missing = MISSING;
    assert_eq!(
        store
            .retry_now(P, Some(&[a, r_before.id, missing]), 60)
            .await
            .unwrap(),
        2
    );
    for offset in [1, 2] {
        let e = find(&store, P, 0, offset).await;
        assert_eq!(e.status, ParkedStatus::Retrying);
        assert_eq!(e.attempts, 0);
        assert_eq!(e.next_attempt_at, Some(60));
        assert_eq!(e.dead_since, None);
    }
    assert_eq!(store.retry_now(P, None, 70).await.unwrap(), 0);
}

pub async fn remove_tombstones_with_reason<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(
            P,
            vec![retrying(0, 1, "a"), dead(0, 2, "b"), dead(3, 3, "c")],
            0,
            None,
        )
        .await
        .unwrap();
    let ids: Vec<ParkedId> = list_all(&store, P).await.iter().map(|e| e.id).collect();
    let missing = MISSING;

    assert_eq!(
        store
            .remove(P, &[ids[0], ids[2], missing], "skipped", 77, None)
            .await
            .unwrap(),
        2
    );
    assert_eq!(offsets(&list_all(&store, P).await), vec![2]);
    let ts = store.tombstones(P, 10).await.unwrap();
    assert!(ts.iter().all(|t| t.pipeline == P));
    assert_eq!(
        tombstone_summary(&ts),
        vec![
            (0, 1, key("a"), "skipped".into(), 77),
            (3, 3, key("c"), "skipped".into(), 77),
        ]
    );
    assert_eq!(
        store
            .remove(P, &[ids[0]], "skipped", 78, None)
            .await
            .unwrap(),
        0
    );
    assert_eq!(store.tombstones(P, 10).await.unwrap().len(), 2);
}

pub async fn remove_where_tombstones_by_status<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(
            P,
            vec![retrying(0, 1, "a"), dead(0, 2, "b"), dead(3, 3, "c")],
            0,
            None,
        )
        .await
        .unwrap();
    store.park(Q, vec![dead(0, 9, "q")], 0, None).await.unwrap();

    let dead = Some(ParkedStatus::Dead);
    assert_eq!(
        store.remove_where(P, dead, "discarded", 77).await.unwrap(),
        2
    );
    assert_eq!(offsets(&list_all(&store, P).await), vec![1]);
    assert_eq!(
        tombstone_summary(&store.tombstones(P, 10).await.unwrap()),
        vec![
            (0, 2, key("b"), "discarded".into(), 77),
            (3, 3, key("c"), "discarded".into(), 77),
        ]
    );
    assert_eq!(
        store.remove_where(P, dead, "discarded", 78).await.unwrap(),
        0
    );

    assert_eq!(store.remove_where(P, None, "all", 79).await.unwrap(), 1);
    assert!(list_all(&store, P).await.is_empty());
    let ts = store.tombstones(P, 10).await.unwrap();
    assert_eq!(ts.len(), 3);
    assert_eq!(
        (ts[0].partition, ts[0].log_offset.0, ts[0].group_key.clone()),
        (0, 1, key("a"))
    );
    assert_eq!((ts[0].reason.as_str(), ts[0].at), ("all", 79));
    assert_eq!(store.usage(P).await.unwrap(), ParkedUsage::default());

    // Other pipelines are untouched.
    assert_eq!(offsets(&list_all(&store, Q).await), vec![9]);
    assert!(store.tombstones(Q, 10).await.unwrap().is_empty());
}

pub async fn tombstone_is_listed<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let t = |pipeline: &str, offset: u64, at: i64| Tombstone {
        pipeline: pipeline.into(),
        partition: 2,
        log_offset: Offset(offset),
        group_key: key("k"),
        reason: "delivery_failed".into(),
        at,
    };
    assert!(store.tombstones(P, 10).await.unwrap().is_empty());
    store
        .tombstone(vec![t(P, 1, 10), t(Q, 2, 10), t(P, 3, 5)], None)
        .await
        .unwrap();
    store.tombstone(vec![t(P, 4, 1)], None).await.unwrap();
    store.tombstone(vec![], None).await.unwrap();

    // Most recently written first: by write order, not by `at` or offset.
    assert_eq!(
        store.tombstones(P, 10).await.unwrap(),
        vec![t(P, 4, 1), t(P, 3, 5), t(P, 1, 10)]
    );
    assert_eq!(
        store.tombstones(P, 2).await.unwrap(),
        vec![t(P, 4, 1), t(P, 3, 5)]
    );
    assert_eq!(store.tombstones(Q, 10).await.unwrap(), vec![t(Q, 2, 10)]);
    // Writing tombstones does not touch parked entries.
    assert_eq!(store.usage(P).await.unwrap(), ParkedUsage::default());
}

pub async fn pipelines_are_isolated<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let x = key("x");
    // The same (partition, offset) in two pipelines are distinct entries.
    store
        .park(P, vec![retrying(0, 1, "x"), dead(0, 2, "y")], 0, None)
        .await
        .unwrap();
    store.park(Q, vec![dead(0, 1, "z")], 0, None).await.unwrap();
    assert_eq!(list_all(&store, P).await.len(), 2);
    let q = list_all(&store, Q).await;
    assert_eq!(q.len(), 1);
    assert_eq!(q[0].pipeline, Q);
    assert_eq!(q[0].group_key, key("z"));
    assert_eq!(store.usage(Q).await.unwrap().messages, 1);

    assert!(
        store
            .blocked_keys(Q, 0, std::slice::from_ref(&x), Blocking::DeadBlocks)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        due_all(&store, Q, 0, 0, Blocking::DeadSkips)
            .await
            .is_empty()
    );

    // Operator operations stay within their pipeline.
    let p_ids: Vec<ParkedId> = list_all(&store, P).await.iter().map(|e| e.id).collect();
    assert_eq!(store.retry_now(Q, Some(&p_ids), 5).await.unwrap(), 0);
    assert_eq!(
        store.remove(Q, &p_ids, "skipped", 5, None).await.unwrap(),
        0
    );
    assert_eq!(store.retry_now(P, None, 5).await.unwrap(), 1);
    assert_eq!(find(&store, Q, 0, 1).await.status, ParkedStatus::Dead);
    assert_eq!(store.expire_dead(P, i64::MAX, 5).await.unwrap(), 0);
    assert_eq!(store.purge_oldest(P, 0, 0, "full", 5).await.unwrap(), 2);
    assert_eq!(list_all(&store, Q).await, q);
    assert!(store.tombstones(Q, 10).await.unwrap().is_empty());
    assert_eq!(store.expire_dead(Q, i64::MAX, 6).await.unwrap(), 1);
    assert_eq!(store.tombstones(P, 10).await.unwrap().len(), 2);
    assert_eq!(store.tombstones(Q, 10).await.unwrap().len(), 1);
}

pub async fn partitions_are_isolated<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let k = key("k");
    // Key k has a lower offset in partition 1, which must not block partition 0.
    store
        .park(P, vec![retrying(0, 5, "k"), retrying(1, 3, "k")], 0, None)
        .await
        .unwrap();
    assert_eq!(
        due_all(&store, P, 0, 0, Blocking::DeadBlocks).await,
        vec![vec![5]]
    );
    assert_eq!(
        due_all(&store, P, 1, 0, Blocking::DeadBlocks).await,
        vec![vec![3]]
    );
    assert!(
        store
            .blocked_keys(P, 2, std::slice::from_ref(&k), Blocking::DeadBlocks)
            .await
            .unwrap()
            .is_empty()
    );

    // The same offset in two partitions are distinct entries.
    store
        .park(P, vec![retrying(1, 5, "j")], 0, None)
        .await
        .unwrap();
    let in_one = ParkedFilter {
        partition: Some(1),
        ..all()
    };
    assert_eq!(offsets(&store.list(P, in_one).await.unwrap()), vec![3, 5]);

    let one = find(&store, P, 1, 3).await.id;
    store.delivered(one, None).await.unwrap();
    assert_eq!(
        store
            .blocked_keys(P, 0, std::slice::from_ref(&k), Blocking::DeadBlocks)
            .await
            .unwrap(),
        vec![k.clone()]
    );
    assert!(
        store
            .blocked_keys(P, 1, std::slice::from_ref(&k), Blocking::DeadBlocks)
            .await
            .unwrap()
            .is_empty()
    );
}

/// `max_keys` caps the keys returned; it must not cap the entries considered before heads are
/// picked.
pub async fn due_limit_applies_after_head_selection<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(
            P,
            vec![
                retrying(0, 1, "k"),
                retrying(0, 2, "k"),
                retrying(0, 3, "k"),
                retrying(0, 4, "l"),
            ],
            0,
            None,
        )
        .await
        .unwrap();
    for blocking in [Blocking::DeadBlocks, Blocking::DeadSkips] {
        let due = store
            .due(P, 0, 0, blocking, 2, 10, usize::MAX)
            .await
            .unwrap();
        assert_eq!(runs(&due), vec![vec![1, 2, 3], vec![4]], "{blocking:?}");
        let due = store
            .due(P, 0, 0, blocking, 1, 1, usize::MAX)
            .await
            .unwrap();
        assert_eq!(runs(&due), vec![vec![1]], "{blocking:?}");
    }
    // A key whose head is not due does not take one of the `max_keys` places.
    store
        .park(P, vec![scheduled(0, 0, "x", 1000)], 0, None)
        .await
        .unwrap();
    let due = store
        .due(P, 0, 0, Blocking::DeadBlocks, 1, 10, usize::MAX)
        .await
        .unwrap();
    assert_eq!(runs(&due), vec![vec![1, 2, 3]]);
}

/// `max_total` caps the entries across all returned runs: runs are taken in head-offset order,
/// and the last one is cut short (its tail stays parked) rather than skipping ahead.
pub async fn due_respects_total_budget<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let mut entries: Vec<_> = (1..=4).map(|o| retrying(0, o, "k")).collect();
    entries.extend((5..=7).map(|o| retrying(0, o, "l")));
    store.park(P, entries, 0, None).await.unwrap();
    for blocking in [Blocking::DeadBlocks, Blocking::DeadSkips] {
        let due = store.due(P, 0, 0, blocking, 10, 10, 5).await.unwrap();
        assert_eq!(runs(&due), vec![vec![1, 2, 3, 4], vec![5]], "{blocking:?}");
        let due = store.due(P, 0, 0, blocking, 10, 10, 4).await.unwrap();
        assert_eq!(runs(&due), vec![vec![1, 2, 3, 4]], "{blocking:?}");
    }
}

/// A retrying head that `failed` turns dead keeps its key blocked under `DeadBlocks`.
pub async fn failed_to_dead_keeps_key_blocked_under_deadblocks<S: ParkingStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let k = key("k");
    store
        .park(P, vec![retrying(0, 1, "k"), retrying(0, 2, "k")], 0, None)
        .await
        .unwrap();
    let head = find(&store, P, 0, 1).await.id;
    store
        .failed(
            head,
            ParkedStatus::Dead,
            2,
            None,
            "fatal".into(),
            ErrorInfo::default(),
            0,
            None,
        )
        .await
        .unwrap();

    assert!(
        due_all(&store, P, 0, 0, Blocking::DeadBlocks)
            .await
            .is_empty()
    );
    assert_eq!(
        store
            .blocked_keys(P, 0, std::slice::from_ref(&k), Blocking::DeadBlocks)
            .await
            .unwrap(),
        vec![k.clone()]
    );
    assert_eq!(
        due_all(&store, P, 0, 0, Blocking::DeadSkips).await,
        vec![vec![2]]
    );
}

/// Reviving an entry behind a head that is not due does not make the key due.
pub async fn retry_now_on_non_head_does_not_make_it_due<S: ParkingStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    store
        .park(
            P,
            vec![scheduled(0, 1, "k", 10_000), dead(0, 2, "k")],
            0,
            None,
        )
        .await
        .unwrap();
    let behind = find(&store, P, 0, 2).await.id;
    assert_eq!(store.retry_now(P, Some(&[behind]), 50).await.unwrap(), 1);
    assert!(
        due_all(&store, P, 0, 50, Blocking::DeadBlocks)
            .await
            .is_empty()
    );
}

/// `any_parked` is true exactly while the partition has an entry of any status, and is scoped to
/// its pipeline and partition.
pub async fn any_parked_reflects_entries<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    assert!(!store.any_parked(P, 0).await.unwrap(), "empty store");
    store
        .park(P, vec![retrying(0, 1, "k"), dead(0, 2, "d")], 0, None)
        .await
        .unwrap();
    assert!(store.any_parked(P, 0).await.unwrap(), "parked entries");
    assert!(!store.any_parked(P, 1).await.unwrap(), "other partition");
    assert!(!store.any_parked(Q, 0).await.unwrap(), "other pipeline");

    // A dead entry alone counts (it may still block its key or be retried by an operator).
    let retrying_id = find(&store, P, 0, 1).await.id;
    store
        .remove(P, &[retrying_id], "skipped", 0, None)
        .await
        .unwrap();
    assert!(store.any_parked(P, 0).await.unwrap(), "only a dead entry");

    let dead_id = find(&store, P, 0, 2).await.id;
    assert_eq!(
        store
            .remove(P, &[dead_id], "discarded", 0, None)
            .await
            .unwrap(),
        1
    );
    assert!(!store.any_parked(P, 0).await.unwrap(), "all discarded");
}

/// Park three entries in partition 0 and return the ids of the first two (a, b) and the third (c).
async fn park_abc<S: ParkingStore>(store: &S) -> (ParkedId, ParkedId, ParkedId) {
    store
        .park(
            P,
            vec![
                retrying(0, 1, "a"),
                retrying(0, 2, "b"),
                retrying(0, 3, "c"),
            ],
            0,
            None,
        )
        .await
        .unwrap();
    let ids: Vec<ParkedId> = list_all(store, P).await.iter().map(|e| e.id).collect();
    (ids[0], ids[1], ids[2])
}

/// The lease epoch every redelivery check below begins its records with.
const E: u64 = 3;

/// A recorded redelivery reads back as written (its epoch included), per pipeline and partition.
pub async fn begin_and_pending_redelivery_round_trip<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let (a, b, _) = park_abc(&store).await;
    assert_eq!(store.pending_redelivery(P, 0).await.unwrap(), None);
    store
        .begin_redelivery(P, 0, 7, E, &[a, b], None)
        .await
        .unwrap();
    assert_eq!(
        store.pending_redelivery(P, 0).await.unwrap(),
        Some(PendingRedelivery {
            partition: 0,
            seq: 7,
            epoch: E,
            ids: vec![a, b]
        })
    );
    assert_eq!(store.pending_redelivery(P, 1).await.unwrap(), None);
    assert_eq!(store.pending_redelivery(Q, 0).await.unwrap(), None);
    // Nothing else changed.
    assert_eq!(list_all(&store, P).await.len(), 3);
}

/// At most one record per (pipeline, partition); a second begin changes nothing.
pub async fn second_begin_is_rejected<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let (a, b, c) = park_abc(&store).await;
    store
        .begin_redelivery(P, 0, 7, E, &[a, b], None)
        .await
        .unwrap();
    let err = store
        .begin_redelivery(P, 0, 8, E, &[c], None)
        .await
        .unwrap_err();
    match err {
        ParkError::RedeliveryPending {
            pipeline,
            partition,
            seq,
        } => assert_eq!((pipeline.as_str(), partition, seq), (P, 0, 7)),
        other => panic!("expected RedeliveryPending, got {other:?}"),
    }
    assert_eq!(
        store.pending_redelivery(P, 0).await.unwrap(),
        Some(PendingRedelivery {
            partition: 0,
            seq: 7,
            epoch: E,
            ids: vec![a, b]
        })
    );
    // Other partitions and pipelines take their own record.
    store
        .begin_redelivery(P, 1, 8, E, &[c], None)
        .await
        .unwrap();
    store.begin_redelivery(Q, 0, 8, E, &[], None).await.unwrap();
}

/// Finish deletes the carried entries (no tombstones) and the record.
pub async fn finish_redelivery_deletes_ids_and_record<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let (a, b, c) = park_abc(&store).await;
    store
        .begin_redelivery(P, 0, 7, E, &[a, b], None)
        .await
        .unwrap();
    // Another pipeline's finish touches nothing here.
    assert_eq!(store.finish_redelivery(Q, 0, 7, E, None).await.unwrap(), 0);
    assert_eq!(store.finish_redelivery(P, 0, 7, E, None).await.unwrap(), 2);
    let left = list_all(&store, P).await;
    assert_eq!(left.iter().map(|e| e.id).collect::<Vec<_>>(), vec![c]);
    assert_eq!(store.pending_redelivery(P, 0).await.unwrap(), None);
    assert!(store.tombstones(P, 10).await.unwrap().is_empty());
    // A second finish finds no record.
    assert_eq!(store.finish_redelivery(P, 0, 7, E, None).await.unwrap(), 0);
}

/// Ids an operator removed meanwhile are not an error and are not counted.
pub async fn finish_redelivery_ignores_removed_ids<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let (a, b, _) = park_abc(&store).await;
    store
        .begin_redelivery(P, 0, 7, E, &[a, b], None)
        .await
        .unwrap();
    assert_eq!(store.remove(P, &[a], "skipped", 5, None).await.unwrap(), 1);
    assert_eq!(store.finish_redelivery(P, 0, 7, E, None).await.unwrap(), 1);
    assert_eq!(store.pending_redelivery(P, 0).await.unwrap(), None);
    assert_eq!(list_all(&store, P).await.len(), 1);
    // Only the operator's removal left a tombstone.
    assert_eq!(store.tombstones(P, 10).await.unwrap().len(), 1);
}

/// Finish with a seq other than the record's changes nothing.
pub async fn finish_redelivery_with_other_seq_is_noop<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let (a, b, _) = park_abc(&store).await;
    store
        .begin_redelivery(P, 0, 7, E, &[a, b], None)
        .await
        .unwrap();
    assert_eq!(store.finish_redelivery(P, 0, 6, E, None).await.unwrap(), 0);
    assert_eq!(
        store.pending_redelivery(P, 0).await.unwrap(),
        Some(PendingRedelivery {
            partition: 0,
            seq: 7,
            epoch: E,
            ids: vec![a, b]
        })
    );
    assert_eq!(list_all(&store, P).await.len(), 3);
}

/// Abandon drops the record and keeps the entries; another seq or epoch, or no record, is a
/// no-op.
pub async fn abandon_redelivery_keeps_entries<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let (a, b, _) = park_abc(&store).await;
    let before = list_all(&store, P).await;
    store.abandon_redelivery(P, 0, 7, E, None).await.unwrap(); // no record
    store
        .begin_redelivery(P, 0, 7, E, &[a, b], None)
        .await
        .unwrap();
    store.abandon_redelivery(P, 0, 6, E, None).await.unwrap(); // other seq
    store
        .abandon_redelivery(P, 0, 7, E + 1, None)
        .await
        .unwrap(); // other epoch
    assert!(store.pending_redelivery(P, 0).await.unwrap().is_some());
    store.abandon_redelivery(P, 0, 7, E, None).await.unwrap();
    assert_eq!(store.pending_redelivery(P, 0).await.unwrap(), None);
    assert_eq!(list_all(&store, P).await, before);
    // The slot is free again.
    store
        .begin_redelivery(P, 0, 8, E, &[a], None)
        .await
        .unwrap();
}

/// Finish with the record's seq but another epoch (another worker's record) changes nothing.
pub async fn finish_redelivery_with_other_epoch_is_noop<S: ParkingStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let (a, b, _) = park_abc(&store).await;
    store
        .begin_redelivery(P, 0, 7, E, &[a, b], None)
        .await
        .unwrap();
    assert_eq!(
        store.finish_redelivery(P, 0, 7, E + 1, None).await.unwrap(),
        0
    );
    assert_eq!(
        store.pending_redelivery(P, 0).await.unwrap(),
        Some(PendingRedelivery {
            partition: 0,
            seq: 7,
            epoch: E,
            ids: vec![a, b]
        })
    );
    assert_eq!(list_all(&store, P).await.len(), 3);
}

/// `get` finds an entry by id within its pipeline only.
pub async fn get_returns_entry_of_pipeline_only<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(P, vec![retrying(0, 1, "a"), dead(1, 2, "b")], 10, None)
        .await
        .unwrap();
    store
        .park(Q, vec![retrying(0, 1, "a")], 10, None)
        .await
        .unwrap();
    let in_p = list_all(&store, P).await;
    let in_q = list_all(&store, Q).await;

    for entry in &in_p {
        assert_eq!(store.get(P, entry.id).await.unwrap().as_ref(), Some(entry));
        assert_eq!(store.get(Q, entry.id).await.unwrap(), None);
    }
    assert_eq!(
        store.get(Q, in_q[0].id).await.unwrap().as_ref(),
        Some(&in_q[0])
    );
    assert_eq!(store.get(P, in_q[0].id).await.unwrap(), None);
    assert_eq!(store.get(P, MISSING).await.unwrap(), None);

    store.delivered(in_p[0].id, None).await.unwrap();
    assert_eq!(store.get(P, in_p[0].id).await.unwrap(), None);
}

/// `list` with `after` returns only ids above it, still in id order and within the limit, so
/// pages chain by the last id of the previous page.
pub async fn list_after_cursor<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    store
        .park(
            P,
            (0..5).map(|o| retrying(o as u32 % 2, o, "k")).collect(),
            0,
            None,
        )
        .await
        .unwrap();
    store
        .park(Q, vec![retrying(0, 0, "k")], 0, None)
        .await
        .unwrap();
    let ids: Vec<ParkedId> = list_all(&store, P).await.iter().map(|e| e.id).collect();
    assert_eq!(ids.len(), 5);

    let page = |after, limit| ParkedFilter {
        after,
        limit,
        ..all()
    };
    let listed = |entries: Vec<Parked>| entries.iter().map(|e| e.id).collect::<Vec<_>>();
    assert_eq!(
        listed(store.list(P, page(None, 2)).await.unwrap()),
        ids[..2]
    );
    assert_eq!(
        listed(store.list(P, page(Some(ids[1]), 2)).await.unwrap()),
        ids[2..4]
    );
    assert_eq!(
        listed(store.list(P, page(Some(ids[3]), 2)).await.unwrap()),
        ids[4..]
    );
    assert!(
        store
            .list(P, page(Some(ids[4]), 2))
            .await
            .unwrap()
            .is_empty()
    );
    // An id below every entry is no filter at all.
    assert_eq!(listed(store.list(P, page(Some(0), 10)).await.unwrap()), ids);

    // `after` combines with the other filters.
    let in_one = ParkedFilter {
        partition: Some(0),
        after: Some(ids[0]),
        ..all()
    };
    assert_eq!(
        listed(store.list(P, in_one).await.unwrap()),
        [ids[2], ids[4]]
    );
}

/// The error kind and status are stored by `park` and `failed` and read back; an entry parked
/// without them reads as kind `unknown`.
pub async fn error_kind_and_status_round_trip<S: ParkingStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let with = |offset, kind, status| NewParked {
        error_info: ErrorInfo { kind, status },
        ..dead(0, offset, "k")
    };
    store
        .park(
            P,
            vec![
                with(1, ErrorKind::Retryable, Some(503)),
                with(2, ErrorKind::Fatal, Some(400)),
                with(3, ErrorKind::Transform, None),
                with(4, ErrorKind::Unknown, None),
                NewParked {
                    last_error: None,
                    error_info: ErrorInfo::default(),
                    ..retrying(0, 5, "k")
                },
            ],
            0,
            None,
        )
        .await
        .unwrap();
    let stored: Vec<ErrorInfo> = list_all(&store, P)
        .await
        .iter()
        .map(|e| e.error_info)
        .collect();
    assert_eq!(
        stored,
        [
            ErrorInfo {
                kind: ErrorKind::Retryable,
                status: Some(503)
            },
            ErrorInfo {
                kind: ErrorKind::Fatal,
                status: Some(400)
            },
            ErrorInfo {
                kind: ErrorKind::Transform,
                status: None
            },
            ErrorInfo::default(),
            ErrorInfo::default(),
        ]
    );

    let fifth = find(&store, P, 0, 5).await;
    let info = ErrorInfo {
        kind: ErrorKind::Fatal,
        status: Some(410),
    };
    store
        .failed(
            fifth.id,
            ParkedStatus::Dead,
            1,
            None,
            "gone".into(),
            info,
            1,
            None,
        )
        .await
        .unwrap();
    assert_eq!(find(&store, P, 0, 5).await.error_info, info);
    // A later failure without a status clears it.
    store
        .failed(
            fifth.id,
            ParkedStatus::Dead,
            2,
            None,
            "bad".into(),
            ErrorInfo::transform(),
            2,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        store.get(P, fifth.id).await.unwrap().unwrap().error_info,
        ErrorInfo::transform()
    );
}

/// The consumer group of pipeline `P`.
fn group() -> ConsumerGroup {
    ConsumerGroup(P.into())
}

fn owner(epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: format!("m{epoch}"),
        epoch,
    }
}

fn fence(partition: u32, epoch: u64) -> OwnerFence {
    OwnerFence {
        group: group(),
        partition,
        epoch,
    }
}

#[track_caller]
fn assert_fenced<T: std::fmt::Debug>(
    result: Result<T, ParkError>,
    partition: u32,
    epoch: u64,
    current: u64,
) {
    match result {
        Err(ParkError::Fenced {
            group: g,
            partition: p,
            epoch: e,
            current: c,
        }) if g == P && (p, e, c) == (partition, epoch, current) => {}
        other => panic!("expected Fenced {{ {partition}, {epoch}, {current} }}, got {other:?}"),
    }
}

/// A park whose fence epoch is below the one the log recorded for its partition (here by a
/// claim) is `Fenced` and stores nothing. An equal or higher epoch parks, and so does a fence
/// on a partition with no recorded epoch.
pub async fn fenced_park_is_rejected_and_writes_nothing<L: LogStore + ?Sized, S: ParkingStore>(
    make: impl AsyncFn() -> (Arc<L>, S),
) {
    let (log, store) = make().await;
    log.claim(&group(), &owner(6), 0).await.unwrap();

    assert_fenced(
        store
            .park(P, vec![retrying(0, 1, "a")], 10, Some(&fence(0, 5)))
            .await,
        0,
        5,
        6,
    );
    assert!(list_all(&store, P).await.is_empty());
    assert_eq!(store.usage(P).await.unwrap(), ParkedUsage::default());
    assert!(!store.any_parked(P, 0).await.unwrap());

    store
        .park(P, vec![retrying(0, 1, "a")], 10, Some(&fence(0, 6)))
        .await
        .unwrap();
    store
        .park(P, vec![retrying(0, 2, "a")], 10, Some(&fence(0, 7)))
        .await
        .unwrap();
    // Partition 1 has no recorded epoch: not fenced.
    store
        .park(P, vec![retrying(1, 1, "a")], 10, Some(&fence(1, 5)))
        .await
        .unwrap();
    assert_eq!(list_all(&store, P).await.len(), 3);
}

/// Every other owner-fenced write is `Fenced` under a stale fence and changes nothing.
pub async fn fenced_writes_are_rejected_and_change_nothing<
    L: LogStore + ?Sized,
    S: ParkingStore,
>(
    make: impl AsyncFn() -> (Arc<L>, S),
) {
    let (log, store) = make().await;
    log.claim(&group(), &owner(6), 0).await.unwrap();
    let current = Some(&fence(0, 6));
    store
        .park(
            P,
            vec![retrying(0, 1, "a"), retrying(0, 2, "b")],
            10,
            current,
        )
        .await
        .unwrap();
    let before = list_all(&store, P).await;
    let (a, b) = (before[0].id, before[1].id);
    store
        .begin_redelivery(P, 0, 3, 6, &[a], current)
        .await
        .unwrap();
    let stale = Some(&fence(0, 5));

    assert_fenced(store.delivered(a, stale).await, 0, 5, 6);
    assert_fenced(
        store
            .failed(
                a,
                ParkedStatus::Dead,
                9,
                None,
                "stale".into(),
                ErrorInfo::default(),
                20,
                stale,
            )
            .await,
        0,
        5,
        6,
    );
    assert_fenced(store.remove(P, &[b], "skipped", 20, stale).await, 0, 5, 6);
    let stone = Tombstone {
        pipeline: P.into(),
        partition: 0,
        log_offset: Offset(9),
        group_key: key("c"),
        reason: "at_most_once_failed".into(),
        at: 20,
    };
    assert_fenced(store.tombstone(vec![stone.clone()], stale).await, 0, 5, 6);
    assert_fenced(store.finish_redelivery(P, 0, 3, 6, stale).await, 0, 5, 6);
    assert_fenced(store.abandon_redelivery(P, 0, 3, 6, stale).await, 0, 5, 6);

    assert_eq!(list_all(&store, P).await, before);
    assert!(store.tombstones(P, 10).await.unwrap().is_empty());
    assert_eq!(
        store.pending_redelivery(P, 0).await.unwrap(),
        Some(PendingRedelivery {
            partition: 0,
            seq: 3,
            epoch: 6,
            ids: vec![a],
        })
    );

    // The current owner's writes go through.
    assert_eq!(
        store.finish_redelivery(P, 0, 3, 6, current).await.unwrap(),
        1
    );
    store.tombstone(vec![stone], current).await.unwrap();
    store
        .failed(
            b,
            ParkedStatus::Dead,
            2,
            None,
            "boom".into(),
            ErrorInfo::default(),
            20,
            current,
        )
        .await
        .unwrap();
    assert_eq!(
        store.remove(P, &[b], "skipped", 20, current).await.unwrap(),
        1
    );
    assert!(list_all(&store, P).await.is_empty());
}

/// A redelivery record under a stale fence is `Fenced` and records nothing.
pub async fn fenced_redelivery_begin_is_rejected<L: LogStore + ?Sized, S: ParkingStore>(
    make: impl AsyncFn() -> (Arc<L>, S),
) {
    let (log, store) = make().await;
    log.claim(&group(), &owner(6), 0).await.unwrap();
    store
        .park(P, vec![retrying(0, 1, "a")], 10, Some(&fence(0, 6)))
        .await
        .unwrap();
    let id = list_all(&store, P).await[0].id;
    assert_fenced(
        store
            .begin_redelivery(P, 0, 1, 5, &[id], Some(&fence(0, 5)))
            .await,
        0,
        5,
        6,
    );
    assert_eq!(store.pending_redelivery(P, 0).await.unwrap(), None);
    store
        .begin_redelivery(P, 0, 1, 6, &[id], Some(&fence(0, 6)))
        .await
        .unwrap();
    assert_eq!(
        store
            .pending_redelivery(P, 0)
            .await
            .unwrap()
            .map(|r| r.epoch),
        Some(6)
    );
}

/// Operator calls pass no fence and work whatever epoch the log recorded.
pub async fn unfenced_operator_calls_still_work<L: LogStore + ?Sized, S: ParkingStore>(
    make: impl AsyncFn() -> (Arc<L>, S),
) {
    let (log, store) = make().await;
    log.claim(&group(), &owner(u64::from(u32::MAX)), 0)
        .await
        .unwrap();
    store
        .park(
            P,
            vec![dead(0, 1, "a"), dead(0, 2, "b"), retrying(0, 3, "c")],
            10,
            None,
        )
        .await
        .unwrap();
    let ids: Vec<_> = list_all(&store, P).await.iter().map(|e| e.id).collect();
    assert_eq!(store.retry_now(P, Some(&ids[..1]), 20).await.unwrap(), 1);
    assert_eq!(
        store
            .remove(P, &ids[1..2], "discarded", 20, None)
            .await
            .unwrap(),
        1
    );
    store
        .failed(
            ids[2],
            ParkedStatus::Dead,
            1,
            None,
            "x".into(),
            ErrorInfo::default(),
            20,
            None,
        )
        .await
        .unwrap();
    store.delivered(ids[0], None).await.unwrap();
    store
        .begin_redelivery(P, 0, 1, 1, &[ids[2]], None)
        .await
        .unwrap();
    store.abandon_redelivery(P, 0, 1, 1, None).await.unwrap();
    store
        .tombstone(
            vec![Tombstone {
                pipeline: P.into(),
                partition: 0,
                log_offset: Offset(7),
                group_key: key("d"),
                reason: "at_most_once_failed".into(),
                at: 20,
            }],
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .remove_where(P, Some(ParkedStatus::Dead), "discarded", 30)
            .await
            .unwrap(),
        1
    );
    assert!(list_all(&store, P).await.is_empty());
    assert_eq!(store.tombstones(P, 10).await.unwrap().len(), 3);
}

/// D14: owner A (epoch 5) parks; B takes the partition over and claims it with epoch 6, before
/// it commits anything; A, stalled past its local checks, then parks a newer offset: `Fenced`,
/// nothing stored. B's park of that offset succeeds.
pub async fn stale_park_after_takeover_is_fenced<L: LogStore + ?Sized, S: ParkingStore>(
    make: impl AsyncFn() -> (Arc<L>, S),
) {
    let (log, store) = make().await;
    let a = fence(0, 5);
    log.claim(&group(), &owner(5), 0).await.unwrap();
    store
        .park(P, vec![retrying(0, 1, "k")], 10, Some(&a))
        .await
        .unwrap();

    log.claim(&group(), &owner(6), 0).await.unwrap();
    assert_fenced(
        store.park(P, vec![retrying(0, 2, "k")], 11, Some(&a)).await,
        0,
        5,
        6,
    );
    store
        .park(P, vec![dead(0, 2, "k")], 12, Some(&fence(0, 6)))
        .await
        .unwrap();
    let stored = list_all(&store, P).await;
    assert_eq!(offsets(&stored), [1, 2]);
    assert_eq!(stored[1].status, ParkedStatus::Dead);
    assert_eq!(stored[1].created_at, 12);
}

/// Run every owner-fencing check.
pub async fn run_fenced<L: LogStore + ?Sized, S: ParkingStore>(
    make: impl AsyncFn() -> (Arc<L>, S),
) {
    fenced_park_is_rejected_and_writes_nothing(&make).await;
    fenced_writes_are_rejected_and_change_nothing(&make).await;
    fenced_redelivery_begin_is_rejected(&make).await;
    unfenced_operator_calls_still_work(&make).await;
    stale_park_after_takeover_is_fenced(&make).await;
}

pub async fn run_all<S: ParkingStore>(make: impl AsyncFn() -> S) {
    park_is_idempotent_on_offset(&make).await;
    blocked_keys_reflects_retrying_entries(&make).await;
    dead_blocks_under_deadblocks_only(&make).await;
    due_returns_runs_in_head_order(&make).await;
    due_run_stops_at_dead_or_not_due(&make).await;
    due_run_len_caps_each_run(&make).await;
    due_respects_next_attempt_at(&make).await;
    failed_updates_attempts_and_schedule(&make).await;
    usage_counts_messages_and_bytes(&make).await;
    stats_split_by_status(&make).await;
    purge_oldest_tombstones_and_fits_limits(&make).await;
    expire_dead_only_touches_old_dead(&make).await;
    expire_dead_counts_from_death_not_park(&make).await;
    retry_now_revives_dead(&make).await;
    remove_tombstones_with_reason(&make).await;
    remove_where_tombstones_by_status(&make).await;
    tombstone_is_listed(&make).await;
    pipelines_are_isolated(&make).await;
    partitions_are_isolated(&make).await;
    due_limit_applies_after_head_selection(&make).await;
    due_respects_total_budget(&make).await;
    failed_to_dead_keeps_key_blocked_under_deadblocks(&make).await;
    retry_now_on_non_head_does_not_make_it_due(&make).await;
    any_parked_reflects_entries(&make).await;
    begin_and_pending_redelivery_round_trip(&make).await;
    second_begin_is_rejected(&make).await;
    finish_redelivery_deletes_ids_and_record(&make).await;
    finish_redelivery_ignores_removed_ids(&make).await;
    finish_redelivery_with_other_seq_is_noop(&make).await;
    finish_redelivery_with_other_epoch_is_noop(&make).await;
    abandon_redelivery_keeps_entries(&make).await;
    get_returns_entry_of_pipeline_only(&make).await;
    list_after_cursor(&make).await;
    error_kind_and_status_round_trip(&make).await;
}
