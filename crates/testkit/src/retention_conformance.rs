//! Behaviour every `LogRetention` must have. Call `run_all` from a backend's tests; checks that
//! need a backend's own view (its audit rows) take it as a closure.

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use walle_core::Change;
use walle_core::audit::{AuditEvent, AuditResult};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogError, LogStore, Offset, WriterLease,
};
use walle_core::parking::OwnerFence;
use walle_core::retention::{
    Discard, DiscardKind, FORGET_GROUP_ACTION, FloorRaise, ForgetBy, LimitKind, LogRetention,
    Trimmed,
};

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
async fn fill<L: LogStore>(log: &L, partition: u32, count: u64, size: u64, lsn: &mut u64) {
    for _ in 0..count {
        log.append(&writer(), partition, batch(size, lsn))
            .await
            .unwrap();
    }
}

/// Commit `group` at `at` in `partition` (joining it first).
async fn commit<L: LogStore>(log: &L, name: &str, partition: u32, at: u64) {
    let g = group(name);
    log.join(&g, &consumer(), partition).await.unwrap();
    log.commit(&g, &consumer(), partition, Offset(at))
        .await
        .unwrap();
}

async fn trim_all<L: LogRetention>(log: &L, partition: u32) -> Trimmed {
    log.trim(partition, Duration::ZERO, ALL)
        .await
        .unwrap()
        .expect("no other process holds the trim lock")
}

async fn start<L: LogRetention>(log: &L, partition: u32) -> Offset {
    log.usage().await.unwrap().partitions[partition as usize].start
}

/// Batches of 5: A committed 30 and B committed 10 → the log starts at 10, and B reads from it.
pub async fn trim_keeps_everything_a_group_needs<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(2).await;
    let p = 1;
    let mut lsn = 1;
    fill(&log, p, 10, 5, &mut lsn).await;
    commit(&log, "a", p, 30).await;
    commit(&log, "b", p, 10).await;
    let trimmed = trim_all(&log, p).await;
    assert_eq!(
        trimmed,
        Trimmed {
            partition: p,
            batches: 2,
            entries: 10,
            bytes: trimmed.bytes,
            start: Offset(10),
        }
    );
    assert!(trimmed.bytes > 0);
    assert_eq!(start(&log, p).await, Offset(10));
    let read = log.read(p, Offset(10), 1).await.unwrap();
    assert_eq!(read[0].offset, Offset(10));
    // The other partition is untouched, and a second trim finds nothing.
    assert_eq!(start(&log, 0).await, Offset(0));
    let again = trim_all(&log, p).await;
    assert_eq!((again.batches, again.entries, again.bytes), (0, 0, 0));
    assert_eq!(again.start, Offset(10));
}

/// B committed 10 with a floor of 25 (batches of 10): the floor counts, and the batch holding
/// 25 is kept, so the log starts at 20.
pub async fn trim_counts_floors<L: LogStore + LogRetention>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    let mut lsn = 1;
    fill(&log, 0, 5, 10, &mut lsn).await;
    commit(&log, "a", 0, 30).await;
    commit(&log, "b", 0, 10).await;
    log.raise_floors(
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
    let trimmed = trim_all(&log, 0).await;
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
pub async fn trim_with_no_groups_keeps_everything<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(1).await;
    let mut lsn = 1;
    fill(&log, 0, 4, 3, &mut lsn).await;
    let trimmed = trim_all(&log, 0).await;
    assert_eq!(
        trimmed,
        Trimmed {
            partition: 0,
            batches: 0,
            entries: 0,
            bytes: 0,
            start: Offset(0),
        }
    );
    assert_eq!(log.read(0, Offset(0), 100).await.unwrap().len(), 12);
}

/// With `keep = 1h`, nothing appended just now is trimmed, even though every group is past it.
pub async fn trim_respects_keep<L: LogStore + LogRetention>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    let mut lsn = 1;
    fill(&log, 0, 4, 3, &mut lsn).await;
    commit(&log, "a", 0, 12).await;
    let trimmed = log
        .trim(0, Duration::from_secs(3600), ALL)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((trimmed.batches, trimmed.start), (0, Offset(0)));
    assert_eq!(start(&log, 0).await, Offset(0));
    // Without `keep` it all goes.
    assert_eq!(trim_all(&log, 0).await.start, Offset(12));
}

/// 50 trimmable batches of 2, `max_batches = 20`: 20 are trimmed, and the log starts at the end
/// of the 20th.
pub async fn trim_is_bounded_by_max_batches<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(1).await;
    let mut lsn = 1;
    fill(&log, 0, 50, 2, &mut lsn).await;
    commit(&log, "a", 0, 100).await;
    let trimmed = log.trim(0, Duration::ZERO, 20).await.unwrap().unwrap();
    assert_eq!((trimmed.batches, trimmed.entries), (20, 40));
    assert_eq!(trimmed.start, Offset(40));
    assert_eq!(start(&log, 0).await, Offset(40));
    let next = log.trim(0, Duration::ZERO, 20).await.unwrap().unwrap();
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
pub async fn floors_only_move_up<L: LogStore + LogRetention>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    let mut lsn = 1;
    fill(&log, 0, 5, 10, &mut lsn).await;
    commit(&log, "g", 0, 10).await;
    log.raise_floors("g", &[raise("g", 0, 40)])
        .await
        .unwrap()
        .unwrap();
    let lower = log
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
    let higher = log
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
pub async fn raise_records_floor_raised_once<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(2).await;
    let mut lsn = 1;
    fill(&log, 0, 5, 10, &mut lsn).await;
    fill(&log, 1, 5, 10, &mut lsn).await;
    commit(&log, "g", 0, 10).await;
    commit(&log, "g", 1, 35).await;
    let written = log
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
    log.raise_floors("g", &[raise("g", 0, 30)])
        .await
        .unwrap()
        .unwrap();
    let stored = log.discards("g", None, 10).await.unwrap();
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(stored[0].1, *d);
}

/// Skips are recorded as given (the store stamps `at`) and listed after the floor raises, in
/// sequence order, per pipeline, paged by sequence number.
pub async fn discards_list_by_pipeline_in_order<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(1).await;
    let mut lsn = 1;
    fill(&log, 0, 5, 10, &mut lsn).await;
    commit(&log, "g", 0, 10).await;
    commit(&log, "h", 0, 0).await;
    log.raise_floors("g", &[raise("g", 0, 40)])
        .await
        .unwrap()
        .unwrap();
    log.raise_floors("h", &[raise("h", 0, 20)])
        .await
        .unwrap()
        .unwrap();
    let skip = Discard {
        pipeline: "g".into(),
        partition: 0,
        from: Offset(10),
        to: Offset(40),
        entries: 30,
        kind: DiscardKind::Skipped,
        reason: LimitKind::Messages,
        at: 0,
    };
    log.record_skip(&skip, None).await.unwrap();
    let all = log.discards("g", None, 10).await.unwrap();
    assert_eq!(all.len(), 2);
    assert!(all[0].0 < all[1].0);
    assert_eq!(all[0].1.kind, DiscardKind::FloorRaised);
    assert_eq!(
        all[1].1,
        Discard {
            at: all[1].1.at,
            ..skip
        }
    );
    assert!(all[1].1.at > 0);
    let page = log.discards("g", Some(all[0].0), 10).await.unwrap();
    assert_eq!(page, all[1..].to_vec());
    assert_eq!(log.discards("g", None, 1).await.unwrap(), all[..1].to_vec());
    assert!(
        log.discards("g", Some(all[1].0), 10)
            .await
            .unwrap()
            .is_empty()
    );
    let h = log.discards("h", None, 10).await.unwrap();
    assert_eq!((h.len(), h[0].1.to), (1, Offset(20)));
    assert!(log.discards("none", None, 10).await.unwrap().is_empty());
}

/// Batches of 1, 2 and 3 changes; a group committed inside the middle one reports the bytes of
/// the last two and the middle one's append time; the partition reports all three.
pub async fn usage_reports_bytes_entries_and_age<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(2).await;
    let mut lsn = 1;
    let batches: Vec<Vec<Change>> = (1..=3).map(|n| batch(n, &mut lsn)).collect();
    let sizes: Vec<u64> = batches
        .iter()
        .map(|b| serde_json::to_vec(b).unwrap().len() as u64)
        .collect();
    for b in &batches {
        log.append(&writer(), 0, b.clone()).await.unwrap();
    }
    commit(&log, "g", 0, 2).await;
    commit(&log, "done", 0, 6).await;
    let spans = log.oldest_batches(0, Offset(0), 10).await.unwrap();
    assert_eq!(
        spans
            .iter()
            .map(|s| (s.start.0, s.end.0, s.bytes))
            .collect::<Vec<_>>(),
        vec![(0, 1, sizes[0]), (1, 3, sizes[1]), (3, 6, sizes[2])]
    );
    // From inside a batch, from its start, and bounded by `limit`.
    assert_eq!(
        log.oldest_batches(0, Offset(2), 10).await.unwrap(),
        spans[1..]
    );
    assert_eq!(
        log.oldest_batches(0, Offset(3), 1).await.unwrap(),
        spans[2..]
    );
    assert!(
        log.oldest_batches(0, Offset(6), 10)
            .await
            .unwrap()
            .is_empty()
    );

    let usage = log.usage().await.unwrap();
    assert!(usage.now >= spans[2].created_at, "{usage:?}");
    assert_eq!(usage.partitions.len(), 2);
    let p0 = &usage.partitions[0];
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
    let p1 = &usage.partitions[1];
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

    // A floor at a batch boundary counts from that batch.
    log.raise_floors("g", &[raise("g", 0, 3)])
        .await
        .unwrap()
        .unwrap();
    let usage = log.usage().await.unwrap();
    let g = &usage.groups[1];
    assert_eq!(g.floor, Some(Offset(3)));
    assert_eq!((g.entries, g.bytes), (3, sizes[2]));
    assert_eq!(g.oldest, Some(spans[2].created_at));
    // After a trim the partition counts only what is retained.
    trim_all(&log, 0).await;
    let p0 = &log.usage().await.unwrap().partitions[0];
    assert_eq!((p0.start, p0.bytes), (Offset(3), sizes[2]));
    assert_eq!(p0.oldest, Some(spans[2].created_at));
}

/// Forgetting a group releases what it held: it has no committed offset or floor any more, and
/// the next trim deletes what only it needed.
pub async fn forget_group_releases_retention<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(2).await;
    let mut lsn = 1;
    fill(&log, 0, 4, 5, &mut lsn).await;
    fill(&log, 1, 4, 5, &mut lsn).await;
    commit(&log, "a", 0, 20).await;
    commit(&log, "a", 1, 20).await;
    commit(&log, "old", 0, 5).await;
    commit(&log, "old", 1, 0).await;
    log.raise_floors("old", &[raise("old", 0, 10)])
        .await
        .unwrap()
        .unwrap();
    log.mark_orphans(&BTreeSet::from(["old".to_owned()]), &BTreeSet::new())
        .await
        .unwrap();
    assert_eq!(trim_all(&log, 0).await.start, Offset(10));
    assert_eq!(trim_all(&log, 1).await.start, Offset(0));

    assert_eq!(log.forget_group("old", ForgetBy::Grace).await.unwrap(), 2);
    for p in 0..2 {
        assert_eq!(log.committed(&group("old"), p).await.unwrap(), None);
        assert_eq!(log.floor(&group("old"), p).await.unwrap(), None);
        assert_eq!(trim_all(&log, p).await.start, Offset(20));
    }
    assert!(
        log.usage()
            .await
            .unwrap()
            .groups
            .iter()
            .all(|g| g.group == "a")
    );
    // Its orphan record went too: marking it again starts a new grace period.
    let before = log.usage().await.unwrap().now;
    let marked = log
        .mark_orphans(&BTreeSet::from(["old".to_owned()]), &BTreeSet::new())
        .await
        .unwrap();
    assert!(marked[0].1 >= before, "{marked:?} before {before}");
    // Forgetting an unknown group forgets nothing.
    assert_eq!(log.forget_group("never", ForgetBy::Grace).await.unwrap(), 0);
}

/// Each forget writes one audit row: the actor, `log.forget_group`, `pipeline:<id>`, a fresh
/// request id, `127.0.0.1`, `ok`, and the entries and bytes the group held.
pub async fn forget_group_writes_one_audit_row<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
    audit: impl AsyncFn(&L) -> Vec<AuditEvent>,
) {
    let log = make(2).await;
    let mut lsn = 1;
    fill(&log, 0, 3, 4, &mut lsn).await;
    fill(&log, 1, 2, 4, &mut lsn).await;
    commit(&log, "p1", 0, 4).await;
    commit(&log, "p1", 1, 8).await;
    commit(&log, "p2", 0, 0).await;
    let usage = log.usage().await.unwrap();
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
        log.forget_group(
            "p1",
            ForgetBy::Cli {
                actor: "alice".into()
            }
        )
        .await
        .unwrap(),
        2
    );
    let rows = audit(&log).await;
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
    log.forget_group("p2", ForgetBy::Grace).await.unwrap();
    let rows = audit(&log).await;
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
    assert_eq!(log.forget_group("p2", ForgetBy::Grace).await.unwrap(), 0);
    assert_eq!(audit(&log).await.len(), 2);
}

fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

/// A second mark does not move an orphan's first sighting.
pub async fn mark_orphans_keeps_first_seen<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(1).await;
    let first = log
        .mark_orphans(&names(&["o1"]), &names(&[]))
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].0, "o1");
    tokio::time::sleep(Duration::from_millis(20)).await;
    let second = log
        .mark_orphans(&names(&["o1", "o2"]), &names(&["c"]))
        .await
        .unwrap();
    assert_eq!(second.len(), 2, "{second:?}");
    assert_eq!(second[0], first[0]);
    assert_eq!(second[1].0, "o2");
    assert!(second[1].1 > first[0].1, "{second:?}");
    assert!(
        log.mark_orphans(&names(&[]), &names(&[]))
            .await
            .unwrap()
            .is_empty()
    );
}

/// A group seen configured again loses its orphan record, so its grace starts over.
pub async fn mark_orphans_clears_configured_groups<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(1).await;
    let first = log
        .mark_orphans(&names(&["o1", "o2"]), &names(&[]))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let only_o2 = log
        .mark_orphans(&names(&["o2"]), &names(&["o1"]))
        .await
        .unwrap();
    assert_eq!(only_o2, vec![first[1].clone()]);
    let again = log
        .mark_orphans(&names(&["o1"]), &names(&[]))
        .await
        .unwrap();
    assert!(again[0].1 > first[0].1, "{again:?} vs {first:?}");
}

/// A group with no commits since it joined (a paused pipeline) holds everything after its
/// offset, however far the others are.
pub async fn paused_group_holds_retention<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(1).await;
    let mut lsn = 1;
    fill(&log, 0, 2, 5, &mut lsn).await;
    let paused = group("paused");
    assert_eq!(log.join(&paused, &consumer(), 0).await.unwrap(), Offset(0));
    fill(&log, 0, 4, 5, &mut lsn).await;
    commit(&log, "busy", 0, 30).await;
    assert_eq!(trim_all(&log, 0).await.batches, 0);
    assert_eq!(log.read(0, Offset(0), 100).await.unwrap().len(), 30);
}

/// The read-only views the API serves: orphans are listed without being marked, a pipeline's
/// skipped entries add up (a floor raise does not count), and the physical size is not smaller
/// than the payload it holds.
pub async fn read_only_views_report_orphans_skips_and_size<L: LogStore + LogRetention>(
    make: impl AsyncFn(u32) -> L,
) {
    let log = make(1).await;
    assert!(log.orphans().await.unwrap().is_empty());
    let marked = log
        .mark_orphans(&names(&["o2", "o1"]), &names(&[]))
        .await
        .unwrap();
    assert_eq!(log.orphans().await.unwrap(), marked, "by group, as marked");
    assert_eq!(marked[0].0, "o1");

    assert_eq!(log.discarded_entries("g").await.unwrap(), 0);
    let mut lsn = 1;
    fill(&log, 0, 5, 10, &mut lsn).await;
    commit(&log, "g", 0, 0).await;
    log.raise_floors("g", &[raise("g", 0, 20)])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        log.discarded_entries("g").await.unwrap(),
        0,
        "a raise is not a skip"
    );
    for (from, to) in [(0, 20), (20, 25)] {
        log.record_skip(
            &Discard {
                pipeline: "g".into(),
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
    assert_eq!(log.discarded_entries("g").await.unwrap(), 25);
    assert_eq!(log.discarded_entries("other").await.unwrap(), 0);

    let payload: u64 = log
        .usage()
        .await
        .unwrap()
        .partitions
        .iter()
        .map(|p| p.bytes)
        .sum();
    assert!(payload > 0);
    assert!(log.physical_bytes().await.unwrap() >= payload);
}

/// Vacuuming is allowed wherever retention runs (stores with nothing to vacuum say `true`).
pub async fn vacuum_succeeds<L: LogRetention>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    assert!(log.vacuum().await.unwrap());
}

/// Run every check that needs no backend view against fresh stores built by
/// `make(partitions).await`.
/// `record_skip` is owner-fenced: under a fence whose epoch is below the one recorded for its
/// partition (here by a claim) it is `ConsumerFenced` and records nothing; the current owner's
/// fence, a fence of another partition and no fence all record.
pub async fn record_skip_is_owner_fenced<L: LogStore + LogRetention>(make: impl AsyncFn(u32) -> L) {
    let log = make(2).await;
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
    match log.record_skip(&skip(0), Some(&fence(0, 5))).await {
        Err(LogError::ConsumerFenced {
            group,
            partition: 0,
            epoch: 5,
            current: 6,
            ..
        }) => assert_eq!(group, "g"),
        other => panic!("expected ConsumerFenced, got {other:?}"),
    }
    assert!(log.discards("g", None, 10).await.unwrap().is_empty());
    log.record_skip(&skip(0), Some(&fence(0, 6))).await.unwrap();
    log.record_skip(&skip(1), Some(&fence(1, 5))).await.unwrap();
    log.record_skip(&skip(0), None).await.unwrap();
    assert_eq!(log.discards("g", None, 10).await.unwrap().len(), 3);
}

pub async fn run_all<L: LogStore + LogRetention>(make: impl AsyncFn(u32) -> L) {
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
}
