//! Behaviour every `LogRetention` must have. Call `run_all` from a backend's tests with `make`
//! returning a fresh `LogRetention` root and the view of one namespace its checks append through;
//! checks that need a backend's own view (its audit rows) take it as a closure. Partition
//! arguments of these checks are the view's logical partitions; they trim the namespace's
//! physical ones, found in `usage`.
//!
//! `run_namespaces` checks retention across namespaces and the shared range (decision N6) with
//! `make(partitions, shared)` returning a fresh log whose frozen shared range holds `shared`.

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use walle_core::audit::{AuditEvent, AuditResult};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogError, LogNamespaces, LogStore, Offset,
    SHARED_NAMESPACE, WriterLease,
};
use walle_core::parking::OwnerFence;
use walle_core::retention::{
    Discard, DiscardKind, FORGET_GROUP_ACTION, FloorRaise, ForgetBy, LimitKind, LogRetention,
    PartitionUsage, ReplayHold, Trimmed, UnconsumedBound,
};
use walle_core::{Change, SourceId};

use crate::change;

/// Trim everything trimmable now, in one call.
const ALL: u32 = u32::MAX;

fn writer() -> WriterLease {
    WriterLease {
        writer: "reader:src".into(),
        epoch: 1,
    }
}

fn consumer() -> ConsumerLease {
    ConsumerLease {
        member: "m1".into(),
        epoch: 1,
    }
}

fn group(name: &str) -> ConsumerGroup {
    ConsumerGroup(name.into())
}

/// `n` changes at positions after every earlier call's (`lsn` is advanced past them).
fn batch(n: u64, lsn: &mut u64) -> Vec<Change> {
    let changes = (0..n)
        .map(|i| change("src", *lsn + i, (*lsn + i) as i64))
        .collect();
    *lsn += n;
    changes
}

/// Append `count` batches of `size` changes to `partition`.
async fn fill(log: &dyn LogStore, partition: u32, count: u64, size: u64, lsn: &mut u64) {
    for _ in 0..count {
        log.append(&writer(), partition, batch(size, lsn))
            .await
            .unwrap();
    }
}

/// Commit `group` at `at` in `partition` (joining it first).
async fn commit(log: &dyn LogStore, name: &str, partition: u32, at: u64) {
    let g = group(name);
    log.join(&g, &consumer(), partition).await.unwrap();
    log.commit(&g, &consumer(), partition, Offset(at))
        .await
        .unwrap();
}

/// The usage of the view's logical partition `partition`: the one partition with that index
/// outside the shared range (the checks of `run_all` use one namespace).
async fn own<L: LogRetention>(root: &L, partition: u32) -> PartitionUsage {
    let usage = root.usage().await.unwrap();
    let mut own = usage
        .partitions
        .into_iter()
        .filter(|p| p.namespace != SHARED_NAMESPACE && p.partition == partition);
    let found = own.next().expect("the view's namespace exists");
    assert!(
        own.next().is_none(),
        "one namespace besides the shared range"
    );
    found
}

/// Trim physical partition `physical` of everything trimmable now; with `unconsumed_to`, a
/// partition no group reads up to there, as if `max_messages` had been reached.
async fn trim_physical<L: LogRetention>(
    root: &L,
    physical: u32,
    unconsumed_to: Option<Offset>,
) -> Trimmed {
    let unconsumed = unconsumed_to.map(|to| UnconsumedBound {
        to,
        reason: LimitKind::Messages,
    });
    root.trim(physical, Duration::ZERO, ALL, unconsumed)
        .await
        .unwrap()
        .expect("no other process holds the trim lock")
}

/// Trim the view's logical partition `partition` of everything trimmable now.
async fn trim_all<L: LogRetention>(root: &L, partition: u32) -> Trimmed {
    let physical = own(root, partition).await.physical;
    trim_physical(root, physical, None).await
}

async fn start<L: LogRetention>(root: &L, partition: u32) -> Offset {
    own(root, partition).await.start
}

/// Batches of 5: A committed 30 and B committed 10 → the log starts at 10, and B reads from it.
pub async fn trim_keeps_everything_a_group_needs<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(2).await;
    let p = 1;
    let mut lsn = 1;
    fill(&*log, p, 10, 5, &mut lsn).await;
    commit(&*log, "a", p, 30).await;
    commit(&*log, "b", p, 10).await;
    let trimmed = trim_all(&*root, p).await;
    let usage = own(&*root, p).await;
    assert_eq!(
        trimmed,
        Trimmed {
            namespace: usage.namespace,
            partition: usage.physical,
            batches: 2,
            entries: 10,
            bytes: trimmed.bytes,
            start: Offset(10),
            discard: None,
        }
    );
    assert!(trimmed.bytes > 0);
    assert_eq!(start(&*root, p).await, Offset(10));
    let read = log.read(p, Offset(10), 1).await.unwrap();
    assert_eq!(read[0].offset, Offset(10));
    // The other partition is untouched, and a second trim finds nothing.
    assert_eq!(start(&*root, 0).await, Offset(0));
    let again = trim_all(&*root, p).await;
    assert_eq!((again.batches, again.entries, again.bytes), (0, 0, 0));
    assert_eq!(again.start, Offset(10));
}

/// B committed 10 with a floor of 25 (batches of 10): the floor counts, and the batch holding
/// 25 is kept, so the log starts at 20.
pub async fn trim_counts_floors<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    let mut lsn = 1;
    fill(&*log, 0, 5, 10, &mut lsn).await;
    commit(&*log, "a", 0, 30).await;
    commit(&*log, "b", 0, 10).await;
    root.raise_floors(
        "b",
        &[FloorRaise {
            group: "b".into(),
            partition: 0,
            to: Offset(25),
            reason: LimitKind::Bytes,
        }],
    )
    .await
    .unwrap()
    .expect("no other process holds the limits lock");
    let trimmed = trim_all(&*root, 0).await;
    assert!(trimmed.start <= Offset(25), "{trimmed:?}");
    assert!(trimmed.start >= Offset(20), "{trimmed:?}");
    assert_eq!(trimmed.start, Offset(20));
    assert_eq!(trimmed.entries, 20);
    // B, below its floor, is truncated; at the floor it reads.
    assert!(matches!(
        log.read(0, Offset(10), 1).await,
        Err(LogError::Truncated { start: 20, .. })
    ));
    assert_eq!(
        log.read(0, Offset(25), 1).await.unwrap()[0].offset,
        Offset(25)
    );
}

/// A partition no group has joined keeps everything.
pub async fn trim_with_no_groups_keeps_everything<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    let mut lsn = 1;
    fill(&*log, 0, 4, 3, &mut lsn).await;
    let trimmed = trim_all(&*root, 0).await;
    let usage = own(&*root, 0).await;
    assert_eq!(
        trimmed,
        Trimmed {
            namespace: usage.namespace,
            partition: usage.physical,
            batches: 0,
            entries: 0,
            bytes: 0,
            start: Offset(0),
            discard: None,
        }
    );
    assert_eq!(log.read(0, Offset(0), 100).await.unwrap().len(), 12);
}

/// With `keep = 1h`, nothing appended just now is trimmed, even though every group is past it.
pub async fn trim_respects_keep<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    let mut lsn = 1;
    fill(&*log, 0, 4, 3, &mut lsn).await;
    commit(&*log, "a", 0, 12).await;
    let physical = own(&*root, 0).await.physical;
    let trimmed = root
        .trim(physical, Duration::from_secs(3600), ALL, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((trimmed.batches, trimmed.start), (0, Offset(0)));
    assert_eq!(start(&*root, 0).await, Offset(0));
    // Without `keep` it all goes.
    assert_eq!(trim_all(&*root, 0).await.start, Offset(12));
}

/// 50 trimmable batches of 2, `max_batches = 20`: 20 are trimmed, and the log starts at the end
/// of the 20th.
pub async fn trim_is_bounded_by_max_batches<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    let mut lsn = 1;
    fill(&*log, 0, 50, 2, &mut lsn).await;
    commit(&*log, "a", 0, 100).await;
    let physical = own(&*root, 0).await.physical;
    let trimmed = root
        .trim(physical, Duration::ZERO, 20, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((trimmed.batches, trimmed.entries), (20, 40));
    assert_eq!(trimmed.start, Offset(40));
    assert_eq!(start(&*root, 0).await, Offset(40));
    let next = root
        .trim(physical, Duration::ZERO, 20, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((next.batches, next.start), (20, Offset(80)));
}

fn raise(name: &str, partition: u32, to: u64) -> FloorRaise {
    FloorRaise {
        group: name.into(),
        partition,
        to: Offset(to),
        reason: LimitKind::Messages,
    }
}

/// Raising a floor to 40 then 30 leaves 40; a later raise to 45 starts its record at 40.
pub async fn floors_only_move_up<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    let mut lsn = 1;
    fill(&*log, 0, 5, 10, &mut lsn).await;
    commit(&*log, "g", 0, 10).await;
    root.raise_floors("g", &[raise("g", 0, 40)])
        .await
        .unwrap()
        .unwrap();
    let lower = root
        .raise_floors("g", &[raise("g", 0, 30)])
        .await
        .unwrap()
        .unwrap();
    assert!(lower.is_empty(), "{lower:?}");
    assert_eq!(
        log.floor(&group("g"), 0).await.unwrap(),
        Some(Floor {
            offset: Offset(40),
            reason: LimitKind::Messages
        })
    );
    let higher = root
        .raise_floors("g", &[raise("g", 0, 45)])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(higher.len(), 1);
    assert_eq!((higher[0].from, higher[0].to), (Offset(40), Offset(45)));
    assert_eq!(higher[0].entries, 5);
    assert_eq!(
        log.floor(&group("g"), 0).await.unwrap(),
        Some(Floor {
            offset: Offset(45),
            reason: LimitKind::Messages
        })
    );
}

/// A raise records one `floor_raised` discard from `max(committed, old floor)`; a raise that
/// does not move the floor records nothing, and neither does one below the committed offset.
pub async fn raise_records_floor_raised_once<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(2).await;
    let mut lsn = 1;
    fill(&*log, 0, 5, 10, &mut lsn).await;
    fill(&*log, 1, 5, 10, &mut lsn).await;
    commit(&*log, "g", 0, 10).await;
    commit(&*log, "g", 1, 35).await;
    let written = root
        .raise_floors(
            "g",
            &[
                FloorRaise {
                    reason: LimitKind::Age,
                    ..raise("g", 0, 40)
                },
                raise("g", 1, 30),
            ],
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(written.len(), 1, "{written:?}");
    let d = &written[0];
    assert_eq!(
        (d.pipeline.as_str(), d.partition, d.from, d.to, d.entries),
        ("g", 0, Offset(10), Offset(40), 30)
    );
    assert_eq!(
        (d.kind, d.reason),
        (DiscardKind::FloorRaised, LimitKind::Age)
    );
    assert_eq!(d.namespace, Some(own(&*root, 0).await.namespace));
    assert!(d.at > 0);
    // The raise below the committed offset still set the floor.
    assert_eq!(
        log.floor(&group("g"), 1).await.unwrap(),
        Some(Floor {
            offset: Offset(30),
            reason: LimitKind::Messages
        })
    );
    // The floor reports the limit that raised it.
    assert_eq!(
        log.floor(&group("g"), 0).await.unwrap(),
        Some(Floor {
            offset: Offset(40),
            reason: LimitKind::Age
        })
    );
    root.raise_floors("g", &[raise("g", 0, 30)])
        .await
        .unwrap()
        .unwrap();
    let stored = root.discards("g", None, 10).await.unwrap();
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(stored[0].1, *d);
}

/// Skips are recorded as given (the store stamps `at`) and listed after the floor raises, in
/// sequence order, per pipeline, paged by sequence number.
pub async fn discards_list_by_pipeline_in_order<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    let mut lsn = 1;
    fill(&*log, 0, 5, 10, &mut lsn).await;
    commit(&*log, "g", 0, 10).await;
    commit(&*log, "h", 0, 0).await;
    root.raise_floors("g", &[raise("g", 0, 40)])
        .await
        .unwrap()
        .unwrap();
    root.raise_floors("h", &[raise("h", 0, 20)])
        .await
        .unwrap()
        .unwrap();
    let skip = Discard {
        pipeline: "g".into(),
        namespace: None,
        partition: 0,
        from: Offset(10),
        to: Offset(40),
        entries: 30,
        kind: DiscardKind::Skipped,
        reason: LimitKind::Messages,
        at: 0,
    };
    root.record_skip(&skip, None).await.unwrap();
    let all = root.discards("g", None, 10).await.unwrap();
    assert_eq!(all.len(), 2);
    assert!(all[0].0 < all[1].0);
    assert_eq!(all[0].1.kind, DiscardKind::FloorRaised);
    // A skip that names no namespace records the group's.
    assert_eq!(
        all[1].1,
        Discard {
            at: all[1].1.at,
            namespace: Some(own(&*root, 0).await.namespace),
            ..skip
        }
    );
    assert!(all[1].1.at > 0);
    let page = root.discards("g", Some(all[0].0), 10).await.unwrap();
    assert_eq!(page, all[1..].to_vec());
    assert_eq!(
        root.discards("g", None, 1).await.unwrap(),
        all[..1].to_vec()
    );
    assert!(
        root.discards("g", Some(all[1].0), 10)
            .await
            .unwrap()
            .is_empty()
    );
    let h = root.discards("h", None, 10).await.unwrap();
    assert_eq!((h.len(), h[0].1.to), (1, Offset(20)));
    assert!(root.discards("none", None, 10).await.unwrap().is_empty());
}

/// Batches of 1, 2 and 3 changes; a group committed inside the middle one reports the bytes of
/// the last two and the middle one's append time; the partition reports all three.
pub async fn usage_reports_bytes_entries_and_age<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(2).await;
    let mut lsn = 1;
    let batches: Vec<Vec<Change>> = (1..=3).map(|n| batch(n, &mut lsn)).collect();
    let sizes: Vec<u64> = batches
        .iter()
        .map(|b| serde_json::to_vec(b).unwrap().len() as u64)
        .collect();
    for b in &batches {
        log.append(&writer(), 0, b.clone()).await.unwrap();
    }
    commit(&*log, "g", 0, 2).await;
    commit(&*log, "done", 0, 6).await;
    let ns = own(&*root, 0).await.namespace;
    let spans = root.oldest_batches(&ns, 0, Offset(0), 10).await.unwrap();
    assert_eq!(
        spans
            .iter()
            .map(|s| (s.start.0, s.end.0, s.bytes))
            .collect::<Vec<_>>(),
        vec![(0, 1, sizes[0]), (1, 3, sizes[1]), (3, 6, sizes[2])]
    );
    // From inside a batch, from its start, and bounded by `limit`.
    assert_eq!(
        root.oldest_batches(&ns, 0, Offset(2), 10).await.unwrap(),
        spans[1..]
    );
    assert_eq!(
        root.oldest_batches(&ns, 0, Offset(3), 1).await.unwrap(),
        spans[2..]
    );
    assert!(
        root.oldest_batches(&ns, 0, Offset(6), 10)
            .await
            .unwrap()
            .is_empty()
    );

    let usage = root.usage().await.unwrap();
    assert!(usage.now >= spans[2].created_at, "{usage:?}");
    let mine: Vec<&PartitionUsage> = usage
        .partitions
        .iter()
        .filter(|p| p.namespace == ns)
        .collect();
    assert_eq!(mine.len(), 2);
    let p0 = mine[0];
    assert_eq!(
        (p0.partition, p0.start, p0.end, p0.bytes, p0.oldest),
        (
            0,
            Offset(0),
            Offset(6),
            sizes.iter().sum(),
            Some(spans[0].created_at)
        )
    );
    let p1 = mine[1];
    assert_eq!(p1.partition, 1);
    assert_eq!(
        (p1.start, p1.end, p1.bytes, p1.oldest),
        (Offset(0), Offset(0), 0, None)
    );
    assert_eq!(usage.groups.len(), 2, "{usage:?}");
    let done = &usage.groups[0];
    assert_eq!(
        (
            done.group.as_str(),
            done.committed,
            done.entries,
            done.bytes,
            done.oldest
        ),
        ("done", Offset(6), 0, 0, None)
    );
    let g = &usage.groups[1];
    assert_eq!(
        (g.group.as_str(), g.partition, g.committed, g.floor),
        ("g", 0, Offset(2), None)
    );
    assert_eq!((g.entries, g.bytes), (4, sizes[1] + sizes[2]));
    assert_eq!(g.oldest, Some(spans[1].created_at));
    assert_eq!((g.namespace.as_deref(), g.shared_entries), (Some(&*ns), 0));

    // A floor at a batch boundary counts from that batch.
    root.raise_floors("g", &[raise("g", 0, 3)])
        .await
        .unwrap()
        .unwrap();
    let usage = root.usage().await.unwrap();
    let g = &usage.groups[1];
    assert_eq!(g.floor, Some(Offset(3)));
    assert_eq!((g.entries, g.bytes), (3, sizes[2]));
    assert_eq!(g.oldest, Some(spans[2].created_at));
    // After a trim the partition counts only what is retained.
    trim_all(&*root, 0).await;
    let p0 = own(&*root, 0).await;
    assert_eq!((p0.start, p0.bytes), (Offset(3), sizes[2]));
    assert_eq!(p0.oldest, Some(spans[2].created_at));
}

/// Forgetting a group releases what it held: it has no committed offset or floor any more, and
/// the next trim deletes what only it needed.
pub async fn forget_group_releases_retention<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(2).await;
    let mut lsn = 1;
    fill(&*log, 0, 4, 5, &mut lsn).await;
    fill(&*log, 1, 4, 5, &mut lsn).await;
    commit(&*log, "a", 0, 20).await;
    commit(&*log, "a", 1, 20).await;
    commit(&*log, "old", 0, 5).await;
    commit(&*log, "old", 1, 0).await;
    root.raise_floors("old", &[raise("old", 0, 10)])
        .await
        .unwrap()
        .unwrap();
    root.mark_orphans(&BTreeSet::from(["old".to_owned()]), &BTreeSet::new())
        .await
        .unwrap();
    assert_eq!(trim_all(&*root, 0).await.start, Offset(10));
    assert_eq!(trim_all(&*root, 1).await.start, Offset(0));

    assert_eq!(root.forget_group("old", ForgetBy::Grace).await.unwrap(), 2);
    for p in 0..2 {
        assert_eq!(log.committed(&group("old"), p).await.unwrap(), None);
        assert_eq!(log.floor(&group("old"), p).await.unwrap(), None);
        assert_eq!(trim_all(&*root, p).await.start, Offset(20));
    }
    assert!(
        root.usage()
            .await
            .unwrap()
            .groups
            .iter()
            .all(|g| g.group == "a")
    );
    // Its orphan record went too: marking it again starts a new grace period.
    let before = root.usage().await.unwrap().now;
    let marked = root
        .mark_orphans(&BTreeSet::from(["old".to_owned()]), &BTreeSet::new())
        .await
        .unwrap();
    assert!(marked[0].1 >= before, "{marked:?} before {before}");
    // Forgetting an unknown group forgets nothing.
    assert_eq!(
        root.forget_group("never", ForgetBy::Grace).await.unwrap(),
        0
    );
}

/// Each forget writes one audit row: the actor, `log.forget_group`, `pipeline:<id>`, a fresh
/// request id, `127.0.0.1`, `ok`, and the entries and bytes the group held.
pub async fn forget_group_writes_one_audit_row<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
    audit: impl AsyncFn(&L) -> Vec<AuditEvent>,
) {
    let (root, log) = make(2).await;
    let mut lsn = 1;
    fill(&*log, 0, 3, 4, &mut lsn).await;
    fill(&*log, 1, 2, 4, &mut lsn).await;
    commit(&*log, "p1", 0, 4).await;
    commit(&*log, "p1", 1, 8).await;
    commit(&*log, "p2", 0, 0).await;
    let usage = root.usage().await.unwrap();
    let held = |name: &str| {
        usage
            .groups
            .iter()
            .filter(|g| g.group == name)
            .fold((0, 0), |(e, b), g| (e + g.entries, b + g.bytes))
    };
    let (entries, bytes) = held("p1");
    assert_eq!(entries, 8);
    assert!(bytes > 0);

    assert_eq!(
        root.forget_group(
            "p1",
            ForgetBy::Cli {
                actor: "alice".into()
            }
        )
        .await
        .unwrap(),
        2
    );
    let rows = audit(&root).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(
        (
            row.actor.as_str(),
            row.actor_kind.as_str(),
            row.action.as_str(),
            row.resource.as_str()
        ),
        ("alice", "cli", FORGET_GROUP_ACTION, "pipeline:p1")
    );
    assert_eq!(row.source_addr, IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_eq!(row.result, AuditResult::Ok);
    assert_eq!(
        row.params,
        serde_json::json!({ "entries": entries, "bytes": bytes })
    );
    uuid::Uuid::parse_str(&row.request_id).expect("request_id is a uuid");

    let (entries, bytes) = held("p2");
    root.forget_group("p2", ForgetBy::Grace).await.unwrap();
    let rows = audit(&root).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    let row = rows.iter().find(|r| r.resource == "pipeline:p2").unwrap();
    assert_eq!(
        (row.actor.as_str(), row.actor_kind.as_str()),
        ("walle", "system")
    );
    assert_eq!(
        row.params,
        serde_json::json!({ "entries": entries, "bytes": bytes })
    );
    assert_ne!(rows[0].request_id, rows[1].request_id);

    // Another janitor forgetting the same group after its grace finds nothing and audits nothing.
    assert_eq!(root.forget_group("p2", ForgetBy::Grace).await.unwrap(), 0);
    assert_eq!(audit(&root).await.len(), 2);
}

fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

/// A second mark does not move an orphan's first sighting.
pub async fn mark_orphans_keeps_first_seen<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, _view) = make(1).await;
    let first = root
        .mark_orphans(&names(&["o1"]), &names(&[]))
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].0, "o1");
    tokio::time::sleep(Duration::from_millis(20)).await;
    let second = root
        .mark_orphans(&names(&["o1", "o2"]), &names(&["c"]))
        .await
        .unwrap();
    assert_eq!(second.len(), 2, "{second:?}");
    assert_eq!(second[0], first[0]);
    assert_eq!(second[1].0, "o2");
    assert!(second[1].1 > first[0].1, "{second:?}");
    assert!(
        root.mark_orphans(&names(&[]), &names(&[]))
            .await
            .unwrap()
            .is_empty()
    );
}

/// A group seen configured again loses its orphan record, so its grace starts over.
pub async fn mark_orphans_clears_configured_groups<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, _view) = make(1).await;
    let first = root
        .mark_orphans(&names(&["o1", "o2"]), &names(&[]))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let only_o2 = root
        .mark_orphans(&names(&["o2"]), &names(&["o1"]))
        .await
        .unwrap();
    assert_eq!(only_o2, vec![first[1].clone()]);
    let again = root
        .mark_orphans(&names(&["o1"]), &names(&[]))
        .await
        .unwrap();
    assert!(again[0].1 > first[0].1, "{again:?} vs {first:?}");
}

/// A group with no commits since it joined (a paused pipeline) holds everything after its
/// offset, however far the others are.
pub async fn paused_group_holds_retention<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    let mut lsn = 1;
    fill(&*log, 0, 2, 5, &mut lsn).await;
    let paused = group("paused");
    assert_eq!(log.join(&paused, &consumer(), 0).await.unwrap(), Offset(0));
    fill(&*log, 0, 4, 5, &mut lsn).await;
    commit(&*log, "busy", 0, 30).await;
    assert_eq!(trim_all(&*root, 0).await.batches, 0);
    assert_eq!(log.read(0, Offset(0), 100).await.unwrap().len(), 30);
}

/// The read-only views the API serves: orphans are listed without being marked, a pipeline's
/// skipped entries add up (a floor raise does not count), and the physical size is not smaller
/// than the payload it holds.
pub async fn read_only_views_report_orphans_skips_and_size<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    assert!(root.orphans().await.unwrap().is_empty());
    let marked = root
        .mark_orphans(&names(&["o2", "o1"]), &names(&[]))
        .await
        .unwrap();
    assert_eq!(root.orphans().await.unwrap(), marked, "by group, as marked");
    assert_eq!(marked[0].0, "o1");

    assert_eq!(root.discarded_entries("g").await.unwrap(), 0);
    let mut lsn = 1;
    fill(&*log, 0, 5, 10, &mut lsn).await;
    commit(&*log, "g", 0, 0).await;
    root.raise_floors("g", &[raise("g", 0, 20)])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        root.discarded_entries("g").await.unwrap(),
        0,
        "a raise is not a skip"
    );
    for (from, to) in [(0, 20), (20, 25)] {
        root.record_skip(
            &Discard {
                pipeline: "g".into(),
                namespace: None,
                partition: 0,
                from: Offset(from),
                to: Offset(to),
                entries: to - from,
                kind: DiscardKind::Skipped,
                reason: LimitKind::Messages,
                at: 0,
            },
            None,
        )
        .await
        .unwrap();
    }
    assert_eq!(root.discarded_entries("g").await.unwrap(), 25);
    assert_eq!(root.discarded_entries("other").await.unwrap(), 0);

    let payload: u64 = root
        .usage()
        .await
        .unwrap()
        .partitions
        .iter()
        .map(|p| p.bytes)
        .sum();
    assert!(payload > 0);
    assert!(root.physical_bytes().await.unwrap() >= payload);
}

/// Vacuuming is allowed wherever retention runs (stores with nothing to vacuum say `true`).
pub async fn vacuum_succeeds<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, _view) = make(1).await;
    assert!(root.vacuum().await.unwrap());
}

/// `record_skip` is owner-fenced: under a fence whose epoch is below the one recorded for its
/// partition (here by a claim) it is `ConsumerFenced` and records nothing; the current owner's
/// fence, a fence of another partition and no fence all record.
pub async fn record_skip_is_owner_fenced<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(2).await;
    let mut lsn = 1;
    log.append(&writer(), 0, batch(10, &mut lsn)).await.unwrap();
    let g = group("g");
    let lease = ConsumerLease {
        member: "b".into(),
        epoch: 6,
    };
    log.claim(&g, &lease, 0).await.unwrap();
    let skip = |partition| Discard {
        pipeline: "g".into(),
        namespace: None,
        partition,
        from: Offset(0),
        to: Offset(4),
        entries: 4,
        kind: DiscardKind::Skipped,
        reason: LimitKind::Messages,
        at: 0,
    };
    let fence = |partition, epoch| OwnerFence {
        group: g.clone(),
        partition,
        epoch,
    };
    match root.record_skip(&skip(0), Some(&fence(0, 5))).await {
        Err(LogError::ConsumerFenced {
            group,
            partition: 0,
            epoch: 5,
            current: 6,
            ..
        }) => assert_eq!(group, "g"),
        other => panic!("expected ConsumerFenced, got {other:?}"),
    }
    assert!(root.discards("g", None, 10).await.unwrap().is_empty());
    root.record_skip(&skip(0), Some(&fence(0, 6)))
        .await
        .unwrap();
    root.record_skip(&skip(1), Some(&fence(1, 5)))
        .await
        .unwrap();
    root.record_skip(&skip(0), None).await.unwrap();
    assert_eq!(root.discards("g", None, 10).await.unwrap().len(), 3);
}

/// The consumer row of replay `id` of pipeline `p`, at `at`, as a runner takes it.
async fn replay_at(log: &dyn LogStore, id: &str, partition: u32, at: u64) {
    let g = group(&format!("p~{id}"));
    let row = log.join_at(&g, &consumer(), partition, Offset(at)).await;
    assert_eq!(row.unwrap(), Offset(at));
}

/// What each replay row alone holds under `keep`, as `(replay id, partition, entries)`; the bytes
/// are checked against the batches themselves.
async fn holds<L: LogRetention>(root: &L, keep: Duration) -> Vec<(String, u32, u64)> {
    let holds = root.replay_holds(keep).await.unwrap();
    let mut listed = Vec::new();
    for h in holds {
        let usage = root.usage().await.unwrap();
        let row = usage
            .groups
            .iter()
            .find(|g| g.group == h.group && g.partition == h.partition)
            .expect("a hold is a consumer row's");
        assert_eq!(row.namespace.as_deref(), Some(h.namespace.as_str()));
        assert_eq!(h.entries == 0, h.bytes == 0, "{h:?}");
        let id = h.group.strip_prefix("p~").expect("a replay of p");
        listed.push((id.to_owned(), h.partition, h.entries));
    }
    listed
}

/// `n` as [`holds`] lists replay `id` in partition 0.
fn held(id: &str, n: u64) -> (String, u32, u64) {
    (id.to_owned(), 0, n)
}

/// A replay's consumer row holds the log like any: a trim stops at its cursor, whatever the
/// pipelines are past.
pub async fn replay_group_holds_retention<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    fill(&*log, 0, 4, 5, &mut 1).await;
    replay_at(&*log, "rp-1", 0, 5).await;
    commit(&*log, "p", 0, 20).await;
    assert_eq!(trim_all(&*root, 0).await.start, Offset(5));
    assert_eq!(log.read(0, Offset(5), 1).await.unwrap()[0].offset.0, 5);
}

/// What counts as held by a replay alone ([`ReplayHold`]): whole batches from its cursor that
/// every pipeline's group is past, each replay of several counting them in full; with no
/// pipeline's group, everything from the cursor. And it is what a trim deletes once the replay
/// is gone.
pub async fn replay_holds_what_it_alone_holds<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let now = Duration::ZERO;
    let (root, log) = make(2).await;
    let mut lsn = 1;
    fill(&*log, 0, 4, 5, &mut lsn).await;
    fill(&*log, 1, 1, 5, &mut lsn).await;
    commit(&*log, "p", 0, 0).await;
    commit(&*log, "p", 1, 5).await;
    assert_eq!(root.replay_holds(now).await.unwrap(), []);

    replay_at(&*log, "rp-1", 0, 5).await;
    replay_at(&*log, "rp-1", 1, 0).await;
    let rp1 = async |n| assert_eq!(holds(&*root, now).await[0], held("rp-1", n));
    // The pipeline needs the same entries.
    rp1(0).await;
    // In the other partition it is past them.
    assert_eq!(holds(&*root, now).await[1], ("rp-1".to_owned(), 1, 5));
    let to = async |name: &str, at| {
        log.commit(&group(name), &consumer(), 0, Offset(at))
            .await
            .unwrap();
    };
    // Whole batches: the one the pipeline is inside of is still its own.
    to("p", 12).await;
    rp1(5).await;
    to("p", 20).await;
    rp1(15).await;
    // A slow pipeline holds the same entries: the replay alone holds none.
    commit(&*log, "slow", 0, 5).await;
    rp1(0).await;
    // Its floor counts like a commit.
    let raise = FloorRaise {
        group: "slow".into(),
        partition: 0,
        to: Offset(15),
        reason: LimitKind::Messages,
    };
    root.raise_floors("slow", &[raise]).await.unwrap();
    rp1(10).await;
    root.forget_group("slow", ForgetBy::Grace).await.unwrap();

    // A second replay, inside the batch [10, 15), which no trim splits.
    replay_at(&*log, "rp-2", 0, 12).await;
    let all = holds(&*root, now).await;
    assert_eq!(
        all,
        [held("rp-1", 15), ("rp-1".into(), 1, 5), held("rp-2", 10)]
    );
    // The bytes are the batches'.
    let namespace = own(&*root, 0).await.namespace;
    let spans = root.oldest_batches(&namespace, 0, Offset(5), 10).await;
    let bytes: u64 = spans.unwrap().iter().map(|b| b.bytes).sum();
    let first = root.replay_holds(now).await.unwrap().remove(0);
    assert_eq!(
        first,
        ReplayHold {
            group: "p~rp-1".into(),
            namespace,
            partition: 0,
            entries: 15,
            bytes
        }
    );
    // At the end it holds nothing.
    log.commit(&group("p~rp-2"), &consumer(), 0, Offset(20))
        .await
        .unwrap();
    assert_eq!(holds(&*root, now).await[2], held("rp-2", 0));

    // What a trim deletes without the replay.
    assert_eq!(trim_all(&*root, 0).await.start, Offset(5));
    rp1(15).await;
    root.forget_group("p~rp-1", ForgetBy::Grace).await.unwrap();
    let trimmed = trim_all(&*root, 0).await;
    assert_eq!((trimmed.entries, trimmed.bytes), (15, bytes));

    // No pipeline's group: everything from the cursor counts, the last batch too.
    let (root, log) = make(1).await;
    fill(&*log, 0, 3, 5, &mut 1).await;
    replay_at(&*log, "rp-1", 0, 5).await;
    assert_eq!(holds(&*root, now).await, [held("rp-1", 10)]);
}

/// Only batches past `keep` count, up to the first younger one, as a trim stops there.
/// `set_time(root, physical, start, at)` sets when a batch was appended.
pub async fn replay_holds_stop_at_keep<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&L, u32, Offset, i64),
) {
    const HOUR: Duration = Duration::from_secs(3600);
    let (root, log) = make(1).await;
    fill(&*log, 0, 4, 5, &mut 1).await;
    commit(&*log, "p", 0, 20).await;
    replay_at(&*log, "rp-1", 0, 0).await;
    let at = async |keep| holds(&*root, keep).await[0].2;
    assert_eq!(at(Duration::ZERO).await, 20);
    // Everything is kept anyway: the replay holds nothing extra.
    assert_eq!(at(HOUR).await, 0);
    let usage = root.usage().await.unwrap();
    let physical = own(&*root, 0).await.physical;
    let old = usage.now - 2 * 3_600_000_000;
    // The third batch is young, the fourth old again.
    for start in [0, 5, 15] {
        set_time(&*root, physical, Offset(start), old).await;
    }
    assert_eq!(at(HOUR).await, 10);
    assert_eq!(at(3 * HOUR).await, 0);
    root.forget_group("p~rp-1", ForgetBy::Grace).await.unwrap();
    let trimmed = root.trim(physical, HOUR, ALL, None).await.unwrap().unwrap();
    assert_eq!(trimmed.entries, 10, "what a trim deletes without it");
}

/// With append times in offset order, the run ends exactly at the first batch younger than `keep`,
/// wherever that is and wherever the replay is.
pub async fn replay_holds_find_the_first_young_batch<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&L, u32, Offset, i64),
) {
    const HOUR: Duration = Duration::from_secs(3600);
    let (root, log) = make(1).await;
    let mut lsn = 1;
    let mut starts = vec![0];
    for size in [1, 7, 2, 3, 1, 1, 9] {
        fill(&*log, 0, 1, size, &mut lsn).await;
        starts.push(starts.last().unwrap() + size);
    }
    commit(&*log, "p", 0, *starts.last().unwrap()).await;
    // At the start, inside the second batch and in the last one.
    let replays = [("rp-1", 0, 0), ("rp-2", 4, 1), ("rp-3", 20, 15)];
    for (id, at, _) in replays {
        replay_at(&*log, id, 0, at).await;
    }
    let physical = own(&*root, 0).await.physical;
    let old = root.usage().await.unwrap().now - 2 * 3_600_000_000;
    for (n, &young) in starts.iter().enumerate() {
        let expected = replays.map(|(id, _, first)| held(id, young.saturating_sub(first)));
        assert_eq!(holds(&*root, HOUR).await, expected, "{n} old batches");
        if n + 1 < starts.len() {
            set_time(&*root, physical, Offset(young), old).await;
        }
    }
}

/// A floor would make a replay skip silently: a raise of its group does nothing.
pub async fn replay_group_gets_no_floor<L: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    fill(&*log, 0, 4, 5, &mut 1).await;
    replay_at(&*log, "rp-1", 0, 0).await;
    let raise = FloorRaise {
        group: "p~rp-1".into(),
        partition: 0,
        to: Offset(10),
        reason: LimitKind::Bytes,
    };
    let raised = root.raise_floors("p~rp-1", &[raise]).await.unwrap();
    assert_eq!(raised, Some(Vec::new()));
    assert_eq!(log.floor(&group("p~rp-1"), 0).await.unwrap(), None);
    assert_eq!(root.discards("p~rp-1", None, 10).await.unwrap(), []);
    assert_eq!(trim_all(&*root, 0).await.start, Offset(0));
}

/// Run every check that needs no backend view against fresh stores built by
/// `make(partitions).await`.
pub async fn run_all<L: LogRetention>(make: impl AsyncFn(u32) -> (Arc<L>, Arc<dyn LogStore>)) {
    trim_keeps_everything_a_group_needs(&make).await;
    trim_counts_floors(&make).await;
    trim_with_no_groups_keeps_everything(&make).await;
    trim_respects_keep(&make).await;
    trim_is_bounded_by_max_batches(&make).await;
    floors_only_move_up(&make).await;
    raise_records_floor_raised_once(&make).await;
    discards_list_by_pipeline_in_order(&make).await;
    usage_reports_bytes_entries_and_age(&make).await;
    forget_group_releases_retention(&make).await;
    mark_orphans_keeps_first_seen(&make).await;
    mark_orphans_clears_configured_groups(&make).await;
    paused_group_holds_retention(&make).await;
    vacuum_succeeds(&make).await;
    read_only_views_report_orphans_skips_and_size(&make).await;
    record_skip_is_owner_fenced(&make).await;
    replay_group_holds_retention(&make).await;
    replay_holds_what_it_alone_holds(&make).await;
    replay_group_gets_no_floor(&make).await;
}

fn reader(source: &str) -> WriterLease {
    WriterLease {
        writer: format!("reader:{source}"),
        epoch: 1,
    }
}

/// `n` changes of `source` at positions after every earlier call's.
fn batch_of(source: &str, n: u64, lsn: &mut u64) -> Vec<Change> {
    let changes = (0..n)
        .map(|i| change(source, *lsn + i, (*lsn + i) as i64))
        .collect();
    *lsn += n;
    changes
}

/// The view of namespace `id`.
async fn open<L: LogNamespaces>(root: &L, id: &str) -> Arc<dyn LogStore> {
    root.open(&SourceId::from(id)).await.unwrap()
}

/// The physical partition of namespace `id`'s logical partition `i`.
async fn physical_of<L: LogNamespaces>(root: &L, id: &str, i: u32) -> u32 {
    root.namespaces()
        .await
        .unwrap()
        .into_iter()
        .find(|ns| ns.id == id)
        .expect("the namespace exists")
        .physical(i)
}

/// The usage of physical partition `physical`.
async fn physical_usage<L: LogRetention>(root: &L, physical: u32) -> PartitionUsage {
    root.usage()
        .await
        .unwrap()
        .partitions
        .into_iter()
        .find(|p| p.physical == physical)
        .expect("listed")
}

/// Group `ga` reads `a` at 10, `gb` reads `b` at 0: `a`'s partition trims to 10 and `b`'s keeps
/// everything, each bounded by its own namespace's groups only.
pub async fn namespace_trim_is_bounded_by_its_own_groups<L: LogRetention + LogNamespaces>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> Arc<L>,
) {
    let root = make(1, Vec::new()).await;
    let (a, b) = (open(&*root, "a").await, open(&*root, "b").await);
    let mut lsn = 1;
    for _ in 0..4 {
        a.append(&reader("a"), 0, batch_of("a", 5, &mut lsn))
            .await
            .unwrap();
        b.append(&reader("b"), 0, batch_of("b", 5, &mut lsn))
            .await
            .unwrap();
    }
    commit(&*a, "ga", 0, 10).await;
    assert_eq!(
        b.join(&group("gb"), &consumer(), 0).await.unwrap(),
        Offset(0)
    );
    let (pa, pb) = (
        physical_of(&*root, "a", 0).await,
        physical_of(&*root, "b", 0).await,
    );
    let trimmed = trim_physical(&*root, pa, None).await;
    assert_eq!(
        (
            trimmed.namespace.as_str(),
            trimmed.partition,
            trimmed.batches,
            trimmed.entries,
            trimmed.start
        ),
        ("a", pa, 2, 10, Offset(10))
    );
    let trimmed = trim_physical(&*root, pb, None).await;
    assert_eq!(
        (trimmed.namespace.as_str(), trimmed.batches, trimmed.start),
        ("b", 0, Offset(0))
    );
    assert_eq!(b.read(0, Offset(0), 100).await.unwrap().len(), 20);
    // Usage names each partition's and each group's namespace.
    let usage = root.usage().await.unwrap();
    let a0 = physical_usage(&*root, pa).await;
    assert_eq!(
        (a0.namespace.as_str(), a0.partition, a0.start, a0.end),
        ("a", 0, Offset(10), Offset(20))
    );
    let ga = usage.groups.iter().find(|g| g.group == "ga").unwrap();
    assert_eq!(
        (ga.namespace.as_deref(), ga.entries, ga.shared_entries),
        (Some("a"), 10, 0)
    );
    let gb = usage.groups.iter().find(|g| g.group == "gb").unwrap();
    assert_eq!((gb.namespace.as_deref(), gb.entries), (Some("b"), 20));
}

/// A replay in `a` and a pipeline of `b` that is behind: another namespace's group does not need
/// `a`'s entries, so the replay alone holds them.
pub async fn replay_holds_ignore_other_namespaces<L: LogRetention + LogNamespaces>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> Arc<L>,
) {
    let root = make(1, Vec::new()).await;
    let (a, b) = (open(&*root, "a").await, open(&*root, "b").await);
    let mut lsn = 1;
    for (log, source) in [(&a, "a"), (&b, "b")] {
        let batch = batch_of(source, 5, &mut lsn);
        log.append(&reader(source), 0, batch).await.unwrap();
    }
    commit(&*a, "pa", 0, 5).await;
    commit(&*b, "pb", 0, 0).await;
    replay_at(&*a, "rp-1", 0, 0).await;
    assert_eq!(holds(&*root, Duration::ZERO).await, [held("rp-1", 5)]);
}

/// A replay that starts in the frozen shared range (`E_0 = 4`) holds both segments of its stream,
/// each against the groups that read it: the shared one against every group of the partition, its
/// namespace's against that namespace's. With no pipeline's group, the shared one, which no trim
/// would touch, counts nothing. `unadopt` clears the namespace of a group's row.
pub async fn replay_holds_span_the_shared_range<L: LogRetention + LogNamespaces>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> Arc<L>,
    unadopt: impl AsyncFn(&L, &str, u32),
) {
    let shared = (1..=4).map(|n| (0, change("a", n, n as i64))).collect();
    let root = make(1, shared).await;
    let (a, b) = (open(&*root, "a").await, open(&*root, "b").await);
    assert_eq!(a.shared_end(0).await.unwrap(), Offset(4));
    let mut lsn = 10;
    for _ in 0..2 {
        let batch = batch_of("a", 5, &mut lsn);
        a.append(&reader("a"), 0, batch).await.unwrap();
    }
    replay_at(&*a, "rp-1", 0, 1).await;
    let alone = async || holds(&*root, Duration::ZERO).await[0].2;
    assert_eq!(alone().await, 10, "no pipeline: its namespace's part");
    commit(&*a, "pa", 0, 14).await;
    assert_eq!(alone().await, 13, "3 shared and 10 of its own");
    commit(&*b, "pb", 0, 2).await;
    assert_eq!(alone().await, 11, "b's group still needs the last 2 shared");
    // A row with no namespace yet may be any source's.
    unadopt(&*root, "pb", 0).await;
    assert_eq!(alone().await, 1);
    root.forget_group("pb", ForgetBy::Grace).await.unwrap();
    assert_eq!(alone().await, 13);
    let bytes = root.replay_holds(Duration::ZERO).await.unwrap()[0].bytes;
    root.forget_group("p~rp-1", ForgetBy::Grace).await.unwrap();
    let own = physical_of(&*root, "a", 0).await;
    let first = trim_physical(&*root, 0, None).await;
    assert_eq!(first.entries, 4, "with the one below its cursor");
    let second = trim_physical(&*root, own, None).await;
    assert_eq!(second.entries, 10);
    assert!(bytes > second.bytes && bytes < first.bytes + second.bytes);
}

/// Shared partition 0 holds entries of `a` and `b` (`E_0 = 4`); `ga` is past `E_0` and `gb` at
/// 1: the shared partition trims only to 1, and to empty once `gb` reaches `E_0`.
pub async fn shared_trim_waits_for_every_group<L: LogRetention + LogNamespaces>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> Arc<L>,
) {
    let shared = vec![
        (0, change("a", 1, 1)),
        (0, change("b", 1, 1)),
        (0, change("a", 2, 2)),
        (0, change("b", 2, 2)),
    ];
    let root = make(1, shared).await;
    let (a, b) = (open(&*root, "a").await, open(&*root, "b").await);
    assert_eq!(a.shared_end(0).await.unwrap(), Offset(4));
    let mut lsn = 10;
    a.append(&reader("a"), 0, batch_of("a", 2, &mut lsn))
        .await
        .unwrap();
    commit(&*a, "ga", 0, 6).await;
    commit(&*b, "gb", 0, 1).await;
    let trimmed = trim_physical(&*root, 0, None).await;
    assert_eq!(
        (
            trimmed.namespace.as_str(),
            trimmed.partition,
            trimmed.entries,
            trimmed.start
        ),
        (SHARED_NAMESPACE, 0, 1, Offset(1))
    );
    // `a`'s own partition is bounded by `ga` only.
    let pa = physical_of(&*root, "a", 0).await;
    assert_eq!(trim_physical(&*root, pa, None).await.start, Offset(6));
    b.commit(&group("gb"), &consumer(), 0, Offset(4))
        .await
        .unwrap();
    let trimmed = trim_physical(&*root, 0, None).await;
    assert_eq!((trimmed.entries, trimmed.start), (3, Offset(4)));
    let shared = physical_usage(&*root, 0).await;
    assert_eq!(
        (shared.start, shared.end, shared.bytes, shared.oldest),
        (Offset(4), Offset(4), 0, None)
    );
}

/// A row with no namespace (written before namespaces, its pipeline not joined since) at `E_0`
/// holds `a`'s and `b`'s partition 0 at their starts; forgotten, it holds nothing. `unadopt`
/// clears the namespace of a group's row in a partition.
pub async fn unadopted_group_holds_every_namespace<L: LogRetention + LogNamespaces>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> Arc<L>,
    unadopt: impl AsyncFn(&L, &str, u32),
) {
    let root = make(1, vec![(0, change("a", 1, 1)), (0, change("b", 1, 1))]).await;
    let (a, b) = (open(&*root, "a").await, open(&*root, "b").await);
    let mut lsn = 10;
    a.append(&reader("a"), 0, batch_of("a", 2, &mut lsn))
        .await
        .unwrap();
    b.append(&reader("b"), 0, batch_of("b", 2, &mut lsn))
        .await
        .unwrap();
    commit(&*a, "ga", 0, 4).await;
    commit(&*b, "gb", 0, 4).await;
    commit(&*a, "old", 0, 2).await;
    unadopt(&*root, "old", 0).await;
    let usage = root.usage().await.unwrap();
    let old = usage.groups.iter().find(|g| g.group == "old").unwrap();
    assert_eq!(
        (old.namespace.as_deref(), old.entries, old.shared_entries),
        (None, 0, 0)
    );
    let (pa, pb) = (
        physical_of(&*root, "a", 0).await,
        physical_of(&*root, "b", 0).await,
    );
    for p in [pa, pb] {
        let trimmed = trim_physical(&*root, p, None).await;
        assert_eq!((trimmed.batches, trimmed.start), (0, Offset(2)), "{p}");
    }
    // The shared range is below every group's position.
    assert_eq!(trim_physical(&*root, 0, None).await.start, Offset(2));
    root.forget_group("old", ForgetBy::Grace).await.unwrap();
    for p in [pa, pb] {
        assert_eq!(trim_physical(&*root, p, None).await.start, Offset(4), "{p}");
    }
}

/// A row written before namespaces and still below `E_0` (its pipeline has not joined since)
/// holds the shared partition at its offset and every namespace's partition at its log start
/// (decision N6); its backlog is measured in the shared range. Forgetting it releases both.
pub async fn unadopted_group_below_the_shared_end_holds_it<L: LogRetention + LogNamespaces>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> Arc<L>,
    unadopt: impl AsyncFn(&L, &str, u32),
) {
    // E_0 = 3, one batch per entry.
    let root = make(
        1,
        vec![
            (0, change("a", 1, 1)),
            (0, change("b", 1, 1)),
            (0, change("a", 2, 2)),
        ],
    )
    .await;
    let (a, b) = (open(&*root, "a").await, open(&*root, "b").await);
    let mut lsn = 10;
    a.append(&reader("a"), 0, batch_of("a", 2, &mut lsn))
        .await
        .unwrap();
    b.append(&reader("b"), 0, batch_of("b", 2, &mut lsn))
        .await
        .unwrap();
    commit(&*a, "ga", 0, 5).await;
    commit(&*b, "gb", 0, 5).await;
    commit(&*a, "old", 0, 1).await;
    unadopt(&*root, "old", 0).await;
    let usage = root.usage().await.unwrap();
    let old = usage.groups.iter().find(|g| g.group == "old").unwrap();
    assert_eq!(
        (old.namespace.as_deref(), old.entries, old.shared_entries),
        (None, 2, 2)
    );
    // The shared partition: only the batch below `old`'s offset goes.
    let trimmed = trim_physical(&*root, 0, None).await;
    assert_eq!((trimmed.batches, trimmed.start), (1, Offset(1)));
    let (pa, pb) = (
        physical_of(&*root, "a", 0).await,
        physical_of(&*root, "b", 0).await,
    );
    for p in [pa, pb] {
        let trimmed = trim_physical(&*root, p, None).await;
        assert_eq!((trimmed.batches, trimmed.start), (0, Offset(3)), "{p}");
    }
    root.forget_group("old", ForgetBy::Grace).await.unwrap();
    assert_eq!(trim_physical(&*root, 0, None).await.start, Offset(3));
    for p in [pa, pb] {
        assert_eq!(trim_physical(&*root, p, None).await.start, Offset(5), "{p}");
    }
}

/// No group reads `c` (one reads `a`): a trim with no `unconsumed_to` keeps everything, one with
/// `Some(o)` deletes the whole batches up to `o` and records what it gave up in the same call
/// (no crash can separate the two); once a group reads `c`, it bounds the trim and nothing is
/// recorded.
pub async fn unconsumed_namespace_trims_to_the_given_bound<L: LogRetention + LogNamespaces>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> Arc<L>,
) {
    let root = make(1, Vec::new()).await;
    let (a, c) = (open(&*root, "a").await, open(&*root, "c").await);
    let mut lsn = 1;
    a.append(&reader("a"), 0, batch_of("a", 2, &mut lsn))
        .await
        .unwrap();
    commit(&*a, "ga", 0, 0).await;
    for _ in 0..3 {
        c.append(&reader("c"), 0, batch_of("c", 2, &mut lsn))
            .await
            .unwrap();
    }
    let pc = physical_of(&*root, "c", 0).await;
    let trimmed = trim_physical(&*root, pc, None).await;
    assert_eq!((trimmed.batches, trimmed.start), (0, Offset(0)));
    let trimmed = trim_physical(&*root, pc, Some(Offset(3))).await;
    assert_eq!(
        (
            trimmed.namespace.as_str(),
            trimmed.batches,
            trimmed.entries,
            trimmed.start
        ),
        ("c", 1, 2, Offset(2))
    );
    let recorded = trimmed.discard.expect("a bounded trim records its discard");
    assert_eq!(
        recorded,
        Discard {
            pipeline: String::new(),
            namespace: Some("c".into()),
            partition: 0,
            from: Offset(0),
            to: Offset(2),
            entries: 2,
            kind: DiscardKind::FloorRaised,
            reason: LimitKind::Messages,
            at: recorded.at,
        }
    );
    let stored = root.discards("", None, 10).await.unwrap();
    assert_eq!(
        stored.iter().map(|(_, d)| d).collect::<Vec<_>>(),
        [&recorded],
        "the store holds the trim's discard"
    );
    let gc = group("gc");
    assert_eq!(c.join(&gc, &consumer(), 0).await.unwrap(), Offset(2));
    let trimmed = trim_physical(&*root, pc, Some(Offset(6))).await;
    assert_eq!((trimmed.batches, trimmed.start), (0, Offset(2)));
    assert_eq!(trimmed.discard, None);
    assert_eq!(root.discards("", None, 10).await.unwrap().len(), 1);
}

/// A group at 1 with `E_0 = 3` and two entries of its namespace after it: 4 entries, 2 of them
/// shared; its bytes and age count from the shared batch holding 1.
pub async fn usage_splits_the_shared_remainder<L: LogRetention + LogNamespaces>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> Arc<L>,
) {
    let shared: Vec<(u32, Change)> = (1..=3)
        .map(|lsn| (0, change("a", lsn, lsn as i64)))
        .collect();
    let mut sizes: Vec<u64> = shared
        .iter()
        .map(|(_, c)| serde_json::to_vec(&vec![c.clone()]).unwrap().len() as u64)
        .collect();
    let root = make(1, shared).await;
    let a = open(&*root, "a").await;
    let mut lsn = 10;
    let own = batch_of("a", 2, &mut lsn);
    sizes.push(serde_json::to_vec(&own).unwrap().len() as u64);
    a.append(&reader("a"), 0, own).await.unwrap();
    commit(&*a, "g", 0, 1).await;

    let spans = root.oldest_batches("a", 0, Offset(1), 10).await.unwrap();
    assert_eq!(
        spans
            .iter()
            .map(|s| (s.start.0, s.end.0, s.bytes))
            .collect::<Vec<_>>(),
        vec![(1, 2, sizes[1]), (2, 3, sizes[2]), (3, 5, sizes[3])]
    );
    let in_shared = root
        .oldest_batches(SHARED_NAMESPACE, 0, Offset(0), 10)
        .await
        .unwrap();
    assert_eq!(
        in_shared.iter().map(|s| s.end.0).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(spans[0], in_shared[1]);

    let usage = root.usage().await.unwrap();
    let g = usage.groups.iter().find(|g| g.group == "g").unwrap();
    assert_eq!(
        (g.namespace.as_deref(), g.entries, g.shared_entries),
        (Some("a"), 4, 2)
    );
    assert_eq!(g.bytes, sizes[1] + sizes[2] + sizes[3]);
    assert_eq!(g.oldest, Some(in_shared[1].created_at));
    let pa = physical_of(&*root, "a", 0).await;
    let a0 = physical_usage(&*root, pa).await;
    assert_eq!(
        (
            a0.namespace.as_str(),
            a0.partition,
            a0.start,
            a0.end,
            a0.bytes
        ),
        ("a", 0, Offset(3), Offset(5), sizes[3])
    );
    let s0 = physical_usage(&*root, 0).await;
    assert_eq!(
        (s0.namespace.as_str(), s0.partition, s0.start, s0.end),
        (SHARED_NAMESPACE, 0, Offset(0), Offset(3))
    );

    // Past `E_0`, nothing is shared.
    a.commit(&group("g"), &consumer(), 0, Offset(4))
        .await
        .unwrap();
    let usage = root.usage().await.unwrap();
    let g = usage.groups.iter().find(|g| g.group == "g").unwrap();
    assert_eq!((g.entries, g.shared_entries, g.bytes), (1, 0, sizes[3]));
    assert_eq!(g.oldest, Some(spans[2].created_at));
}

/// Run every check of retention across namespaces.
pub async fn run_namespaces<L: LogRetention + LogNamespaces>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> Arc<L>,
    unadopt: impl AsyncFn(&L, &str, u32),
) {
    namespace_trim_is_bounded_by_its_own_groups(&make).await;
    shared_trim_waits_for_every_group(&make).await;
    unadopted_group_holds_every_namespace(&make, &unadopt).await;
    unadopted_group_below_the_shared_end_holds_it(&make, &unadopt).await;
    unconsumed_namespace_trims_to_the_given_bound(&make).await;
    usage_splits_the_shared_remainder(&make).await;
    replay_holds_ignore_other_namespaces(&make).await;
    replay_holds_span_the_shared_range(&make, &unadopt).await;
}
