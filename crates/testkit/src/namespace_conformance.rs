//! Behaviour every `LogNamespaces` must have: views are isolated, `open` is idempotent, and a
//! view's stream continues the shared range (decision N2). Call `run_all` and `run_shared` from a
//! backend's tests.
//!
//! `run_shared`'s checks need a log whose frozen shared range holds given entries, built by the
//! backend's `seed(partitions, entries)` (each entry `(partition, change)`, appended in order as
//! writer `reader:<change.source_id>`, as the shared-log reader did), and a way to trim a shared
//! partition, `trim_shared(log, partition, to)`, which deletes its whole batches ending at or
//! before `to`. `run_unadopted`'s checks need `unadopt(log, group, partition)`, which clears the
//! namespace of a consumer row as migration 0017 leaves a row written before it.

use std::time::Duration;

use walle_core::log::{
    ConsumerGroup, ConsumerLease, Deleted, LogError, LogNamespaces, Offset, OffsetRange,
    OldestRetained, SHARED_NAMESPACE, WriterLease,
};
use walle_core::retention::{LimitKind, LogRetention, UnconsumedBound};
use walle_core::{Change, SourceId};

use crate::change;

fn src(id: &str) -> SourceId {
    SourceId::from(id)
}

fn writer(source: &str) -> WriterLease {
    WriterLease {
        writer: format!("reader:{source}"),
        epoch: 1,
    }
}

fn consumer(epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: "m1".into(),
        epoch,
    }
}

fn group(name: &str) -> ConsumerGroup {
    ConsumerGroup(name.into())
}

fn range(start: u64, end: u64) -> OffsetRange {
    OffsetRange {
        start: Offset(start),
        end: Offset(end),
    }
}

/// A change of `source` at position `(lsn, 0)`, keyed by `lsn`.
fn change_of(source: &str, lsn: u64) -> Change {
    change(source, lsn, lsn as i64)
}

/// The shared range of [`run_shared`]'s checks: partition 0 holds a change of `a` and one of `b`.
fn two_sources() -> Vec<(u32, Change)> {
    vec![(0, change_of("a", 1)), (0, change_of("b", 2))]
}

/// An append to `a` is invisible to `b`, whose stream has not moved.
pub async fn views_are_isolated<L: LogNamespaces>(make: impl AsyncFn(u32) -> L) {
    let log = make(2).await;
    let a = log.open(&src("a")).await.unwrap();
    let b = log.open(&src("b")).await.unwrap();
    let a_start = a.end(0).await.unwrap();
    a.append(&writer("a"), 0, vec![change_of("a", 1)])
        .await
        .unwrap();
    assert!(b.read(0, Offset(0), 10).await.unwrap().is_empty());
    assert_eq!(b.end(0).await.unwrap(), a_start);
    let read = a.read(0, a_start, 10).await.unwrap();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].change.source_id, src("a"));
    assert_eq!(a.end(0).await.unwrap(), Offset(a_start.0 + 1));
}

/// Opening a namespace twice gives views on the same streams; every namespace is listed with its
/// own block of partitions, and a block is never reused.
pub async fn open_is_idempotent_and_listed<L: LogNamespaces>(make: impl AsyncFn(u32) -> L) {
    let n = 2;
    let log = make(n).await;
    assert_eq!(log.partitions(), n);
    let a1 = log.open(&src("a")).await.unwrap();
    let a2 = log.open(&src("a")).await.unwrap();
    a1.append(&writer("a"), 1, vec![change_of("a", 1)])
        .await
        .unwrap();
    assert_eq!(a2.read(1, Offset(0), 10).await.unwrap().len(), 1);
    assert_eq!(a2.partitions(), n);

    let listed = log.namespaces().await.unwrap();
    let shared = listed
        .iter()
        .find(|ns| ns.id == SHARED_NAMESPACE)
        .expect("the shared range is listed");
    assert_eq!(shared.base, 0);
    let a = listed
        .iter()
        .find(|ns| ns.id == "a")
        .expect("a is listed")
        .clone();
    for ns in &listed {
        assert_eq!(ns.partitions, n, "{ns:?}");
        assert_eq!(ns.base % n, 0, "{ns:?}");
        assert_eq!(ns.physical(1), ns.base + 1);
    }

    log.open(&src("b")).await.unwrap();
    let listed = log.namespaces().await.unwrap();
    let b = listed.iter().find(|ns| ns.id == "b").expect("b is listed");
    assert!(b.base > a.base, "slots are allocated in order: {listed:?}");
    let mut bases: Vec<u32> = listed.iter().map(|ns| ns.base).collect();
    bases.sort_unstable();
    bases.dedup();
    assert_eq!(bases.len(), listed.len(), "distinct bases: {listed:?}");
    log.open(&src("a")).await.unwrap();
    let again = log.namespaces().await.unwrap();
    assert_eq!(again.iter().find(|ns| ns.id == "a"), Some(&a));
    assert_eq!(again.len(), listed.len());

    assert!(matches!(
        log.open(&src(SHARED_NAMESPACE)).await,
        Err(LogError::Backend(_))
    ));
}

/// Group `g` claimed partition 0 on `a`: claiming or joining it on `b` is refused and records
/// nothing (not even the epoch).
pub async fn namespace_mismatch_is_refused<L: LogNamespaces>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    let a = log.open(&src("a")).await.unwrap();
    let b = log.open(&src("b")).await.unwrap();
    let g = group("g");
    assert_eq!(a.claim(&g, &consumer(1), 0).await.unwrap(), Offset(0));
    mismatch_for(b.claim(&g, &consumer(5), 0).await, "g", "a", "b");
    mismatch_for(b.join(&g, &consumer(5), 0).await, "g", "a", "b");
    mismatch_for(
        b.join_at(&g, &consumer(5), 0, Offset(0)).await,
        "g",
        "a",
        "b",
    );
    mismatch_for(b.claim_existing(&g, &consumer(5), 0).await, "g", "a", "b");
    let refused = b.commit_existing(&g, &consumer(5), 0, Offset(0)).await;
    mismatch_for(refused, "g", "a", "b");
    // Epoch 5 was not recorded: `a` still claims with 3.
    assert_eq!(a.claim(&g, &consumer(3), 0).await.unwrap(), Offset(0));
    // A group that never joined adopts the namespace of its first join.
    let h = group("h");
    assert_eq!(b.join(&h, &consumer(1), 0).await.unwrap(), Offset(0));
    mismatch_for(a.claim(&h, &consumer(1), 0).await, "h", "b", "a");
    let i = group("i");
    b.join_at(&i, &consumer(1), 0, Offset(0)).await.unwrap();
    mismatch_for(a.claim(&i, &consumer(1), 0).await, "i", "b", "a");
}

fn mismatch_for<T: std::fmt::Debug>(result: Result<T, LogError>, g: &str, s: &str, r: &str) {
    match result {
        Err(LogError::NamespaceMismatch {
            group,
            partition: 0,
            stored,
            requested,
        }) => assert_eq!(
            (group.as_str(), stored.as_str(), requested.as_str()),
            (g, s, r)
        ),
        other => panic!("expected NamespaceMismatch, got {other:?}"),
    }
}

/// A commit through another namespace's view of a group's row is refused and changes nothing; a
/// row a commit creates belongs to the committing view's namespace.
pub async fn commit_refuses_a_foreign_namespace<L: LogNamespaces>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    let a = log.open(&src("a")).await.unwrap();
    let b = log.open(&src("b")).await.unwrap();
    let g = group("g");
    let start = a.claim(&g, &consumer(1), 0).await.unwrap();
    a.append(&writer("a"), 0, vec![change_of("a", 1)])
        .await
        .unwrap();
    b.append(&writer("b"), 0, vec![change_of("b", 1)])
        .await
        .unwrap();
    mismatch_for(
        b.commit(&g, &consumer(1), 0, Offset(start.0 + 1)).await,
        "g",
        "a",
        "b",
    );
    assert_eq!(a.committed(&g, 0).await.unwrap(), Some(start));
    a.commit(&g, &consumer(1), 0, Offset(start.0 + 1))
        .await
        .unwrap();
    // A group that first commits (without joining) belongs to the committing view.
    let h = group("h");
    b.commit(&h, &consumer(1), 0, start).await.unwrap();
    mismatch_for(a.commit(&h, &consumer(1), 0, start).await, "h", "b", "a");
    mismatch_for(a.join(&h, &consumer(1), 0).await, "h", "b", "a");
}

/// A row written before namespaces (no namespace recorded) adopts the namespace of the first view
/// that commits to it, as a join or claim would: a pipeline whose worker only commits (an
/// `exactly_once` one in single mode reads its offset with `committed`) still records its
/// namespace, and another namespace's view is refused from then on.
pub async fn commit_adopts_an_unadopted_row<L: LogNamespaces>(
    make: impl AsyncFn(u32) -> L,
    unadopt: impl AsyncFn(&L, &str, u32),
) {
    let log = make(1).await;
    let a = log.open(&src("a")).await.unwrap();
    let b = log.open(&src("b")).await.unwrap();
    let g = group("g");
    let start = a.join(&g, &consumer(1), 0).await.unwrap();
    unadopt(&log, "g", 0).await;
    a.append(&writer("a"), 0, vec![change_of("a", 1)])
        .await
        .unwrap();
    a.commit(&g, &consumer(1), 0, Offset(start.0 + 1))
        .await
        .unwrap();
    mismatch_for(b.join(&g, &consumer(1), 0).await, "g", "a", "b");
    mismatch_for(b.claim(&g, &consumer(1), 0).await, "g", "a", "b");
    mismatch_for(
        b.commit(&g, &consumer(1), 0, Offset(start.0 + 1)).await,
        "g",
        "a",
        "b",
    );
    assert_eq!(a.committed(&g, 0).await.unwrap(), Some(Offset(start.0 + 1)));
}

/// A row with no namespace adopts the view's when `join_at` or `claim_existing` finds it, as it
/// does with `join` and `claim`.
pub async fn join_at_and_claim_existing_adopt_an_unadopted_row<L: LogNamespaces>(
    make: impl AsyncFn(u32) -> L,
    unadopt: impl AsyncFn(&L, &str, u32),
) {
    let log = make(1).await;
    let a = log.open(&src("a")).await.unwrap();
    let b = log.open(&src("b")).await.unwrap();
    for name in ["g", "h"] {
        let start = a.join(&group(name), &consumer(1), 0).await.unwrap();
        unadopt(&log, name, 0).await;
        if name == "g" {
            // Past the end: an existing row is returned whatever `at` is, and still adopted.
            let at = a.join_at(&group(name), &consumer(1), 0, Offset(99)).await;
            assert_eq!(at.unwrap(), start);
        } else {
            let at = a.claim_existing(&group(name), &consumer(1), 0).await;
            assert_eq!(at.unwrap(), Some(start));
        }
        mismatch_for(b.join(&group(name), &consumer(1), 0).await, name, "a", "b");
    }
}

/// Appends to one view do not wake another view's waiter on the same logical partition.
pub async fn views_do_not_wake_each_other<L: LogNamespaces>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    let a = log.open(&src("a")).await.unwrap();
    let b = log.open(&src("b")).await.unwrap();
    let b_end = b.end(0).await.unwrap();
    let waiter = {
        let b = std::sync::Arc::clone(&b);
        tokio::spawn(async move {
            b.wait_for(0, b_end, std::time::Duration::from_millis(800))
                .await
                .unwrap()
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    for lsn in 1..=3 {
        a.append(&writer("a"), 0, vec![change_of("a", lsn)])
            .await
            .unwrap();
    }
    assert!(!waiter.await.unwrap(), "an append to `a` woke `b`'s waiter");
    assert_eq!(b.end(0).await.unwrap(), b_end);
}

/// Below `shared_end` a view reads the shared range (every source's entries); its own appends
/// continue the offsets from there.
pub async fn stream_continues_after_the_shared_end<L: LogNamespaces>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
) {
    let log = seed(2, two_sources()).await;
    let a = log.open(&src("a")).await.unwrap();
    assert_eq!(a.shared_end(0).await.unwrap(), Offset(2));
    assert_eq!(a.shared_end(1).await.unwrap(), Offset(0));
    assert_eq!(a.end(0).await.unwrap(), Offset(2));
    let read = a.read(0, Offset(0), 10).await.unwrap();
    let got: Vec<(u64, &str)> = read
        .iter()
        .map(|e| (e.offset.0, e.change.source_id.0.as_str()))
        .collect();
    assert_eq!(got, [(0, "a"), (1, "b")]);
    assert_eq!(
        a.append(&writer("a"), 0, vec![change_of("a", 10)])
            .await
            .unwrap(),
        range(2, 3)
    );
    assert_eq!(a.end(0).await.unwrap(), Offset(3));
    // Partition 1's shared range is empty: its stream starts at 0.
    assert_eq!(
        a.append(&writer("a"), 1, vec![change_of("a", 11)])
            .await
            .unwrap(),
        range(0, 1)
    );
    // Another namespace continues from the same shared end, independently.
    let b = log.open(&src("b")).await.unwrap();
    assert_eq!(b.end(0).await.unwrap(), Offset(2));
    assert_eq!(b.read(0, Offset(0), 10).await.unwrap().len(), 2);
}

/// One read returns entries of one segment: the shared range up to its end, or the namespace.
pub async fn read_never_mixes_segments<L: LogNamespaces>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
) {
    let log = seed(1, two_sources()).await;
    let a = log.open(&src("a")).await.unwrap();
    a.append(
        &writer("a"),
        0,
        vec![change_of("a", 10), change_of("a", 11)],
    )
    .await
    .unwrap();
    let first = a.read(0, Offset(1), 10).await.unwrap();
    assert_eq!(
        first.iter().map(|e| e.offset.0).collect::<Vec<_>>(),
        [1],
        "stops at the shared end"
    );
    let next = a.read(0, Offset(2), 10).await.unwrap();
    assert_eq!(next.iter().map(|e| e.offset.0).collect::<Vec<_>>(), [2, 3]);
    assert!(next.iter().all(|e| e.change.source_id == src("a")));
}

/// A new group joins at the stream's start: the shared partition's start while it still holds
/// entries, the shared end once it was trimmed to empty.
pub async fn join_starts_at_the_stream_start<L: LogNamespaces>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
    trim_shared: impl AsyncFn(&L, u32, Offset),
) {
    let log = seed(1, two_sources()).await;
    let a = log.open(&src("a")).await.unwrap();
    assert_eq!(
        a.join(&group("g1"), &consumer(1), 0).await.unwrap(),
        Offset(0)
    );
    trim_shared(&log, 0, Offset(1)).await;
    assert_eq!(
        a.join(&group("g2"), &consumer(1), 0).await.unwrap(),
        Offset(1)
    );
    trim_shared(&log, 0, Offset(2)).await;
    assert_eq!(
        a.join(&group("g3"), &consumer(1), 0).await.unwrap(),
        Offset(2)
    );
    match a.read(0, Offset(0), 1).await {
        Err(LogError::Truncated {
            partition: 0,
            offset: 0,
            start: 2,
        }) => {}
        other => panic!("expected Truncated at 2, got {other:?}"),
    }
    // Earlier groups keep their offsets.
    assert_eq!(
        a.join(&group("g1"), &consumer(1), 0).await.unwrap(),
        Offset(0)
    );
}

/// A gap above the shared end: the shared partition still holds entries (a group of `a` needs
/// them) while `b`'s partition was trimmed above `E_0`. `b`'s stream starts at its namespace's
/// start, not at the shared start below the gap: a new group joins (or claims) there, and a read
/// at `E_0` reports that start, so a group that joined there never reads into the gap.
pub async fn join_skips_a_trimmed_gap_above_the_shared_end<L: LogNamespaces + LogRetention>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
) {
    let log = seed(1, two_sources()).await;
    let a = log.open(&src("a")).await.unwrap();
    let b = log.open(&src("b")).await.unwrap();
    assert_eq!(
        a.join(&group("ga"), &consumer(1), 0).await.unwrap(),
        Offset(0)
    );
    assert_eq!(
        b.append(
            &writer("b"),
            0,
            vec![change_of("b", 10), change_of("b", 11)]
        )
        .await
        .unwrap(),
        range(2, 4)
    );
    assert_eq!(
        b.append(&writer("b"), 0, vec![change_of("b", 12)])
            .await
            .unwrap(),
        range(4, 5)
    );
    // No group reads `b`: trim its partition to 4 as an unconsumed namespace (decision N8).
    let base = log
        .namespaces()
        .await
        .unwrap()
        .into_iter()
        .find(|ns| ns.id == "b")
        .expect("b is listed")
        .base;
    let trimmed = log
        .trim(
            base,
            Duration::ZERO,
            100,
            Some(UnconsumedBound {
                to: Offset(4),
                reason: LimitKind::Messages,
            }),
        )
        .await
        .unwrap()
        .expect("the trim lock is free");
    assert_eq!(trimmed.start, Offset(4));
    // The shared range is retained (`ga` holds it) and still readable.
    assert_eq!(b.read(0, Offset(0), 10).await.unwrap().len(), 2);
    assert_eq!(
        b.join(&group("gb"), &consumer(1), 0).await.unwrap(),
        Offset(4)
    );
    assert_eq!(
        b.claim(&group("gc"), &consumer(1), 0).await.unwrap(),
        Offset(4)
    );
    match b.read(0, Offset(2), 10).await {
        Err(LogError::Truncated {
            partition: 0,
            offset: 2,
            start: 4,
        }) => {}
        other => panic!("expected Truncated at 4, got {other:?}"),
    }
    let read = b.read(0, Offset(4), 10).await.unwrap();
    assert_eq!(read.iter().map(|e| e.offset.0).collect::<Vec<_>>(), [4]);
    // `a`'s stream has no gap: it still starts at the shared start.
    assert_eq!(
        a.join(&group("ga2"), &consumer(1), 0).await.unwrap(),
        Offset(0)
    );
}

/// `join_at` checks the whole stream: it starts in the shared range while that holds entries, at
/// the shared end or in the namespace's partition, and below what was trimmed of either segment
/// it is `Truncated` at the stream's start, across a gap included.
pub async fn join_at_spans_the_shared_end<L: LogNamespaces + LogRetention>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
    trim_shared: impl AsyncFn(&L, u32, Offset),
) {
    let log = seed(1, two_sources()).await;
    let a = log.open(&src("a")).await.unwrap();
    for lsn in [10, 11] {
        a.append(&writer("a"), 0, vec![change_of("a", lsn)])
            .await
            .unwrap();
    }
    for at in 0..=4 {
        let g = group(&format!("at{at}"));
        assert_eq!(
            a.join_at(&g, &consumer(1), 0, Offset(at)).await.unwrap(),
            Offset(at)
        );
        assert_eq!(a.committed(&g, 0).await.unwrap(), Some(Offset(at)));
    }
    let past = a.join_at(&group("past"), &consumer(1), 0, Offset(5)).await;
    assert!(matches!(past, Err(LogError::OffsetOutOfRange { .. })));

    // Shared entry 0 is trimmed: the stream starts at 1, still in the shared range.
    trim_shared(&log, 0, Offset(1)).await;
    truncated(
        a.join_at(&group("t0"), &consumer(1), 0, Offset(0)).await,
        0,
        1,
    );
    let g = group("t1");
    a.join_at(&g, &consumer(1), 0, Offset(1)).await.unwrap();
    // The shared range is empty: the stream starts at its end.
    trim_shared(&log, 0, Offset(2)).await;
    truncated(
        a.join_at(&group("t2"), &consumer(1), 0, Offset(1)).await,
        1,
        2,
    );
    assert_eq!(a.committed(&group("t2"), 0).await.unwrap(), None);
    let g = group("t3");
    a.join_at(&g, &consumer(1), 0, Offset(2)).await.unwrap();

    // `b` was trimmed above the shared end while the shared range is retained: no stream crosses
    // the gap, so the shared entries are not `b`'s to join at.
    let log = seed(1, two_sources()).await;
    let b = gapped(&log).await;
    for at in [0, 1, 2, 3] {
        let g = group(&format!("b{at}"));
        truncated(b.join_at(&g, &consumer(1), 0, Offset(at)).await, at, 4);
        assert_eq!(b.committed(&g, 0).await.unwrap(), None);
    }
    b.join_at(&group("b4"), &consumer(1), 0, Offset(4))
        .await
        .unwrap();
}

/// `b`'s view of a log seeded with [`two_sources`], with entries 2 to 4 appended (in two batches)
/// and its partition trimmed to 4: a gap above the shared end, at 2, with the shared range kept.
async fn gapped<L: LogNamespaces + LogRetention>(
    log: &L,
) -> std::sync::Arc<dyn walle_core::log::LogStore> {
    let b = log.open(&src("b")).await.unwrap();
    for batch in [
        vec![change_of("b", 10), change_of("b", 11)],
        vec![change_of("b", 12)],
    ] {
        b.append(&writer("b"), 0, batch).await.unwrap();
    }
    let base = base_of(log, "b").await;
    let bound = UnconsumedBound {
        to: Offset(4),
        reason: LimitKind::Messages,
    };
    let trimmed = log.trim(base, Duration::ZERO, 100, Some(bound)).await;
    assert_eq!(trimmed.unwrap().expect("lock free").start, Offset(4));
    b
}

async fn base_of<L: LogNamespaces>(log: &L, id: &str) -> u32 {
    let listed = log.namespaces().await.unwrap();
    listed.iter().find(|ns| ns.id == id).expect("listed").base
}

fn truncated<T: std::fmt::Debug>(result: Result<T, LogError>, at: u64, from: u64) {
    match result {
        Err(LogError::Truncated {
            partition: 0,
            offset,
            start,
        }) => assert_eq!((offset, start), (at, from)),
        other => panic!("expected Truncated at {from}, got {other:?}"),
    }
}

/// `first_offset_at` searches both segments of the stream, and leaves out a shared range the
/// stream cannot reach (a gap above the shared end). `set_time(log, physical, start, at)` changes
/// the append time of the batch starting at `start`.
pub async fn first_offset_at_spans_the_shared_end<L: LogNamespaces + LogRetention>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
    set_time: impl AsyncFn(&L, u32, Offset, i64),
) {
    let t = 1_700_000_000_000_000;
    let log = seed(1, two_sources()).await;
    let a = log.open(&src("a")).await.unwrap();
    for lsn in [10, 11] {
        a.append(&writer("a"), 0, vec![change_of("a", lsn)])
            .await
            .unwrap();
    }
    let base = base_of(&log, "a").await;
    for (physical, start, at) in [
        (0, 0, t),
        (0, 1, t + 10),
        (base, 2, t + 20),
        (base, 3, t + 30),
    ] {
        set_time(&log, physical, Offset(start), at).await;
    }
    for (at, want) in [(0, 0), (t + 1, 1), (t + 11, 2), (t + 21, 3), (t + 31, 4)] {
        let got = a.first_offset_at(0, at).await.unwrap();
        assert_eq!(got, Offset(want), "at t + {}", at - t);
    }

    let log = seed(1, two_sources()).await;
    let b = gapped(&log).await;
    assert_eq!(b.first_offset_at(0, 0).await.unwrap(), Offset(4));
    assert_eq!(b.first_offset_at(0, i64::MAX).await.unwrap(), Offset(5));
}

/// `oldest` is in the shared range while the stream reaches it, then in the namespace's own
/// partition, and leaves out a shared range beyond a gap. `set_time` as in
/// [`first_offset_at_spans_the_shared_end`]; `trim_shared(log, partition, to)` trims the shared
/// range.
pub async fn oldest_spans_the_shared_end<L: LogNamespaces + LogRetention>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
    trim_shared: impl AsyncFn(&L, u32, Offset),
    set_time: impl AsyncFn(&L, u32, Offset, i64),
) {
    let oldest = |start, append_us| (Offset(start), append_us);
    let read = |oldest: OldestRetained| (oldest.start, oldest.append_us);
    let t = 1_700_000_000_000_000;
    let log = seed(1, two_sources()).await;
    let a = log.open(&src("a")).await.unwrap();
    set_time(&log, 0, Offset(0), t).await;
    set_time(&log, 0, Offset(1), t + 10).await;
    assert_eq!(read(a.oldest(0).await.unwrap()), oldest(0, Some(t)));
    a.append(&writer("a"), 0, vec![change_of("a", 10)])
        .await
        .unwrap();
    let base = base_of(&log, "a").await;
    set_time(&log, base, Offset(2), t + 20).await;
    trim_shared(&log, 0, Offset(1)).await;
    assert_eq!(read(a.oldest(0).await.unwrap()), oldest(1, Some(t + 10)));
    trim_shared(&log, 0, Offset(2)).await;
    assert_eq!(read(a.oldest(0).await.unwrap()), oldest(2, Some(t + 20)));
    // A stream with nothing of its own ends where the shared range did.
    let c = log.open(&src("c")).await.unwrap();
    assert_eq!(read(c.oldest(0).await.unwrap()), oldest(2, None));

    let log = seed(1, two_sources()).await;
    let b = gapped(&log).await;
    let base = base_of(&log, "b").await;
    set_time(&log, base, Offset(4), t + 30).await;
    assert_eq!(read(b.oldest(0).await.unwrap()), oldest(4, Some(t + 30)));
}

/// What `oldest` says was deleted covers both segments of the stream: trims of the shared range,
/// recorded or not (`trim_shared`, which records nothing), trims of the namespace's partition,
/// and a shared range that is still there but out of the stream's reach.
pub async fn deleted_spans_the_shared_end<L: LogNamespaces + LogRetention>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
    trim_shared: impl AsyncFn(&L, u32, Offset),
    set_time: impl AsyncFn(&L, u32, Offset, i64),
) {
    let t = 1_700_000_000_000_000;
    let trim = async |log: &L, physical, to| {
        let bound = UnconsumedBound {
            to: Offset(to),
            reason: LimitKind::Messages,
        };
        let done = log
            .trim(physical, Duration::ZERO, u32::MAX, Some(bound))
            .await;
        assert_eq!(done.unwrap().expect("lock free").start, Offset(to));
    };
    let recorded = |newest_us| Deleted {
        newest_us,
        unrecorded_us: None,
    };
    let make = async || {
        let log = seed(1, two_sources()).await;
        let a = log.open(&src("a")).await.unwrap();
        for lsn in [10, 11] {
            a.append(&writer("a"), 0, vec![change_of("a", lsn)])
                .await
                .unwrap();
        }
        let base = base_of(&log, "a").await;
        let times = [(0, 0), (0, 1), (base, 2), (base, 3)];
        for ((physical, start), i) in times.into_iter().zip(0..) {
            set_time(&log, physical, Offset(start), t + 10 * i).await;
        }
        (log, a, base)
    };

    let (log, a, base) = make().await;
    let deleted = async || a.oldest(0).await.unwrap().deleted;
    assert_eq!(deleted().await, recorded(None));
    trim(&log, 0, 1).await;
    assert_eq!(deleted().await, recorded(Some(t)));
    trim(&log, 0, 2).await;
    assert_eq!(deleted().await, recorded(Some(t + 10)));
    // A namespace made later has the shared range's past and none of its own.
    let c = log.open(&src("c")).await.unwrap();
    assert_eq!(c.oldest(0).await.unwrap().deleted, recorded(Some(t + 10)));
    trim(&log, base, 3).await;
    assert_eq!(deleted().await, recorded(Some(t + 20)));
    assert_eq!(c.oldest(0).await.unwrap().deleted, recorded(Some(t + 10)));

    // Unrecorded in the shared range, recorded in the namespace's.
    let (log, a, base) = make().await;
    let unknown = |newest_us| Deleted {
        newest_us,
        unrecorded_us: Some(i64::MAX),
    };
    trim_shared(&log, 0, Offset(2)).await;
    assert_eq!(a.oldest(0).await.unwrap().deleted, unknown(None));
    trim(&log, base, 3).await;
    assert_eq!(a.oldest(0).await.unwrap().deleted, unknown(Some(t + 20)));
    // Nothing is left there to delete, so no later deletion could record it. A trim that finds
    // the start moved records when it did, once: what is gone was appended before that.
    trim(&log, 0, 2).await;
    let found = a.oldest(0).await.unwrap();
    assert_eq!(found.deleted.newest_us, Some(t + 20));
    let stamp = found.deleted.unrecorded_us.unwrap();
    assert!(t + 100 < stamp && stamp < i64::MAX, "{stamp}");
    // The oldest retained batch is of t + 30.
    assert!(found.may_miss_since(t + 29));
    assert!(!found.may_miss_since(stamp + 1));
    trim(&log, 0, 2).await;
    assert_eq!(a.oldest(0).await.unwrap(), found);
    // A namespace made later, with nothing of its own.
    let c = log.open(&src("c")).await.unwrap().oldest(0).await.unwrap();
    assert_eq!(c.append_us, None);
    assert!(c.may_miss_since(stamp) && !c.may_miss_since(stamp + 1));

    // The shared range is all there, and the stream starts past it.
    let (log, a, base) = make().await;
    set_time(&log, 0, Offset(0), t + 25).await;
    trim(&log, base, 3).await;
    let oldest = a.oldest(0).await.unwrap();
    assert_eq!(oldest.start, Offset(3));
    assert_eq!(oldest.deleted, recorded(Some(t + 25)));
}

/// Replay dedupe of writer `reader:a` continues from what it appended to the shared range.
pub async fn replay_dedupe_spans_the_shared_end<L: LogNamespaces>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
) {
    let log = seed(1, vec![(0, change_of("a", 5))]).await;
    let a = log.open(&src("a")).await.unwrap();
    let replayed = vec![change_of("a", 4), change_of("a", 5), change_of("a", 6)];
    assert_eq!(
        a.append(&writer("a"), 0, replayed).await.unwrap(),
        range(1, 2)
    );
    let read = a.read(0, Offset(1), 10).await.unwrap();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].change.position, change_of("a", 6).position);
    // Another writer has its own dedupe state.
    assert_eq!(
        a.append(&writer("b"), 0, vec![change_of("b", 5)])
            .await
            .unwrap(),
        range(2, 3)
    );
}

/// Run every check that needs no shared range against fresh logs built by `make(partitions)`.
pub async fn run_all<L: LogNamespaces>(make: impl AsyncFn(u32) -> L) {
    views_are_isolated(&make).await;
    open_is_idempotent_and_listed(&make).await;
    namespace_mismatch_is_refused(&make).await;
    commit_refuses_a_foreign_namespace(&make).await;
    views_do_not_wake_each_other(&make).await;
}

/// Run every shared-range check (see the module docs for `seed` and `trim_shared`).
pub async fn run_shared<L: LogNamespaces + LogRetention>(
    seed: impl AsyncFn(u32, Vec<(u32, Change)>) -> L,
    trim_shared: impl AsyncFn(&L, u32, Offset),
) {
    stream_continues_after_the_shared_end(&seed).await;
    read_never_mixes_segments(&seed).await;
    join_starts_at_the_stream_start(&seed, &trim_shared).await;
    join_skips_a_trimmed_gap_above_the_shared_end(&seed).await;
    replay_dedupe_spans_the_shared_end(&seed).await;
    join_at_spans_the_shared_end(&seed, &trim_shared).await;
}

/// Run every check on rows written before namespaces (see the module docs for `unadopt`).
pub async fn run_unadopted<L: LogNamespaces>(
    make: impl AsyncFn(u32) -> L,
    unadopt: impl AsyncFn(&L, &str, u32),
) {
    commit_adopts_an_unadopted_row(&make, &unadopt).await;
    join_at_and_claim_existing_adopt_an_unadopted_row(&make, &unadopt).await;
}
