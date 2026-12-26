//! Behaviour every `LogStore` must have. Call `run_all` from a backend's tests with `make`
//! returning a fresh view (for a `LogNamespaces` backend, a namespace it opened); the checks that
//! trim take the backend's `LogRetention` root with the view.

use std::sync::Arc;
use std::time::{Duration, Instant};

use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogError, LogStore, Offset, OffsetRange, OldestRetained,
    SHARED_NAMESPACE, WriterLease,
};
use walle_core::retention::{ForgetBy, LogRetention};

use crate::change;

fn lease(epoch: u64) -> WriterLease {
    lease_for("reader:src", epoch)
}

fn lease_for(writer: &str, epoch: u64) -> WriterLease {
    WriterLease {
        writer: writer.into(),
        epoch,
    }
}

fn consumer(epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: "m1".into(),
        epoch,
    }
}

fn batch(n: u64, first_lsn: u64) -> Vec<walle_core::Change> {
    (0..n)
        .map(|i| change("src", first_lsn + i, i as i64))
        .collect()
}

fn range(start: u64, end: u64) -> OffsetRange {
    OffsetRange {
        start: Offset(start),
        end: Offset(end),
    }
}

pub async fn append_assigns_contiguous_offsets(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    assert_eq!(
        log.append(&lease(1), 0, batch(3, 10)).await.unwrap(),
        range(0, 3)
    );
    assert_eq!(
        log.append(&lease(1), 0, batch(2, 20)).await.unwrap(),
        range(3, 5)
    );
}

pub async fn empty_append_consumes_nothing(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(2, 1)).await.unwrap();
    assert_eq!(log.append(&lease(1), 0, vec![]).await.unwrap(), range(2, 2));
    assert_eq!(
        log.append(&lease(1), 0, batch(1, 5)).await.unwrap(),
        range(2, 3)
    );
}

/// An empty append records the writer's epoch, and is fenced like any other append.
pub async fn empty_append_fences_lower_epochs(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(2).await;
    assert_eq!(log.append(&lease(5), 0, vec![]).await.unwrap(), range(0, 0));
    match log.append(&lease(4), 1, batch(1, 1)).await {
        Err(LogError::Fenced {
            epoch: 4,
            current: 5,
            ..
        }) => {}
        other => panic!("expected Fenced, got {other:?}"),
    }
    assert!(
        log.read(1, Offset(0), 10).await.unwrap().is_empty(),
        "fenced append wrote data"
    );
    assert!(matches!(
        log.append(&lease(3), 0, vec![]).await,
        Err(LogError::Fenced { .. })
    ));
    assert_eq!(
        log.append(&lease(5), 1, batch(1, 2)).await.unwrap(),
        range(0, 1)
    );
}

pub async fn read_returns_in_order_and_respects_max(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    let written = batch(5, 100);
    log.append(&lease(1), 0, written.clone()).await.unwrap();
    let got = log.read(0, Offset(1), 2).await.unwrap();
    assert_eq!(
        got.iter().map(|e| e.offset).collect::<Vec<_>>(),
        vec![Offset(1), Offset(2)]
    );
    assert_eq!(got[0].change, written[1]);
    assert_eq!(got[1].change, written[2]);
    assert!(log.read(0, Offset(5), 10).await.unwrap().is_empty());
}

pub async fn read_past_end_errors(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(2, 1)).await.unwrap();
    assert!(matches!(
        log.read(0, Offset(3), 10).await,
        Err(LogError::OffsetOutOfRange {
            partition: 0,
            offset: 3
        })
    ));
}

pub async fn partitions_are_independent(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(2).await;
    assert_eq!(log.partitions(), 2);
    assert_eq!(
        log.append(&lease(1), 0, batch(2, 1)).await.unwrap(),
        range(0, 2)
    );
    assert_eq!(
        log.append(&lease(1), 1, batch(1, 3)).await.unwrap(),
        range(0, 1)
    );
}

pub async fn bad_partition_errors(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(2).await;
    assert!(matches!(
        log.append(&lease(1), 2, batch(1, 1)).await,
        Err(LogError::NoSuchPartition(2))
    ));
    assert!(matches!(
        log.read(2, Offset(0), 1).await,
        Err(LogError::NoSuchPartition(2))
    ));
    let g = ConsumerGroup("g".into());
    assert!(matches!(
        log.commit(&g, &consumer(1), 2, Offset(0)).await,
        Err(LogError::NoSuchPartition(2))
    ));
    assert!(matches!(
        log.committed(&g, 2).await,
        Err(LogError::NoSuchPartition(2))
    ));
    assert!(matches!(
        log.join(&g, &consumer(1), 2).await,
        Err(LogError::NoSuchPartition(2))
    ));
    assert!(matches!(
        log.floor(&g, 2).await,
        Err(LogError::NoSuchPartition(2))
    ));
}

pub async fn stale_epoch_is_fenced(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(2), 0, batch(1, 1)).await.unwrap();
    match log.append(&lease(1), 0, batch(3, 2)).await {
        Err(LogError::Fenced {
            writer,
            epoch: 1,
            current: 2,
        }) => assert_eq!(writer, "reader:src"),
        other => panic!("expected Fenced, got {other:?}"),
    }
    assert!(
        log.read(0, Offset(1), 10).await.unwrap().is_empty(),
        "fenced append wrote data"
    );
    assert_eq!(
        log.append(&lease(2), 0, batch(1, 9)).await.unwrap(),
        range(1, 2)
    );
}

pub async fn commit_roundtrip(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    let (g1, g2) = (ConsumerGroup("g1".into()), ConsumerGroup("g2".into()));
    assert_eq!(log.committed(&g1, 0).await.unwrap(), None);
    log.commit(&g1, &consumer(1), 0, Offset(3)).await.unwrap();
    assert_eq!(log.committed(&g1, 0).await.unwrap(), Some(Offset(3)));
    assert_eq!(log.committed(&g2, 0).await.unwrap(), None);
}

pub async fn end_tracks_appends(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    assert_eq!(log.end(0).await.unwrap(), Offset(0));
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    assert_eq!(log.end(0).await.unwrap(), Offset(3));
    log.append(&lease(1), 0, batch(2, 10)).await.unwrap();
    assert_eq!(log.end(0).await.unwrap(), Offset(5));
}

pub async fn wait_for_returns_true_when_data_exists(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(1, 1)).await.unwrap();
    let started = Instant::now();
    assert!(
        log.wait_for(0, Offset(0), Duration::from_secs(1))
            .await
            .unwrap()
    );
    assert!(started.elapsed() < Duration::from_millis(500));
}

pub async fn wait_for_wakes_on_append(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    let writer = Arc::clone(&log);
    let appender = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        writer.append(&lease(1), 0, batch(1, 1)).await.unwrap();
    });
    let started = Instant::now();
    assert!(
        log.wait_for(0, Offset(0), Duration::from_secs(5))
            .await
            .unwrap()
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "wait_for did not wake promptly on append"
    );
    appender.await.unwrap();
}

pub async fn wait_for_times_out(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    let started = Instant::now();
    assert!(
        !log.wait_for(0, Offset(0), Duration::from_millis(100))
            .await
            .unwrap()
    );
    assert!(started.elapsed() >= Duration::from_millis(90));
}

pub async fn stale_consumer_is_fenced(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    log.commit(&g, &consumer(2), 0, Offset(1)).await.unwrap();
    match log.commit(&g, &consumer(1), 0, Offset(2)).await {
        Err(LogError::ConsumerFenced {
            group,
            partition: 0,
            member,
            epoch: 1,
            current: 2,
        }) => {
            assert_eq!(group, "g");
            assert_eq!(member, "m1");
        }
        other => panic!("expected ConsumerFenced, got {other:?}"),
    }
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(1)));
    log.commit(&g, &consumer(2), 0, Offset(2)).await.unwrap();
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(2)));
}

pub async fn commit_cannot_regress(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(5, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    log.commit(&g, &consumer(1), 0, Offset(4)).await.unwrap();
    assert!(matches!(
        log.commit(&g, &consumer(1), 0, Offset(2)).await,
        Err(LogError::CommitRegression {
            partition: 0,
            committed: 4,
            next: 2,
            ..
        })
    ));
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(4)));
    // Re-committing the same offset is allowed.
    log.commit(&g, &consumer(1), 0, Offset(4)).await.unwrap();
}

pub async fn commit_past_end_errors(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(2, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    assert!(matches!(
        log.commit(&g, &consumer(1), 0, Offset(3)).await,
        Err(LogError::OffsetOutOfRange {
            partition: 0,
            offset: 3
        })
    ));
    assert_eq!(log.committed(&g, 0).await.unwrap(), None);
    log.commit(&g, &consumer(1), 0, Offset(2)).await.unwrap();
}

pub async fn read_empty_partition_from_zero_is_empty(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    assert!(log.read(0, Offset(0), 10).await.unwrap().is_empty());
}

pub async fn read_max_zero_is_empty(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(2, 1)).await.unwrap();
    assert!(log.read(0, Offset(0), 0).await.unwrap().is_empty());
}

/// Fencing is per writer across all partitions, not per partition.
pub async fn fencing_spans_partitions(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(2).await;
    log.append(&lease(2), 0, batch(1, 1)).await.unwrap();
    assert!(matches!(
        log.append(&lease(1), 1, batch(1, 2)).await,
        Err(LogError::Fenced {
            epoch: 1,
            current: 2,
            ..
        })
    ));
    assert!(
        log.read(1, Offset(0), 10).await.unwrap().is_empty(),
        "fenced append wrote data"
    );
}

/// Different writers (e.g. a reader and a backfiller of the same source) fence independently.
pub async fn writers_fence_independently(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease_for("reader:src", 7), 0, batch(1, 1))
        .await
        .unwrap();
    assert_eq!(
        log.append(&lease_for("backfill:bf-1", 1), 0, batch(1, 2))
            .await
            .unwrap(),
        range(1, 2)
    );
}

fn lsns(entries: &[walle_core::log::LogEntry]) -> Vec<walle_core::Position> {
    entries.iter().map(|e| e.change.position.clone()).collect()
}

/// Replaying a batch that is already in the log appends nothing.
pub async fn reappending_same_batch_appends_nothing(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    let written = batch(3, 1);
    assert_eq!(
        log.append(&lease(1), 0, written.clone()).await.unwrap(),
        range(0, 3)
    );
    assert_eq!(
        log.append(&lease(1), 0, written).await.unwrap(),
        range(3, 3)
    );
    assert_eq!(log.end(0).await.unwrap(), Offset(3));
}

/// A replay overlapping the log's tail appends only the changes past it.
pub async fn partial_replay_appends_only_new(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap(); // positions 1..=3
    assert_eq!(
        log.append(&lease(1), 0, batch(4, 2)).await.unwrap(), // positions 2..=5
        range(3, 5)
    );
    let tail = log.read(0, Offset(3), 10).await.unwrap();
    assert_eq!(
        lsns(&tail),
        vec![
            walle_core::Position::postgres(4, 0),
            walle_core::Position::postgres(5, 0)
        ]
    );
}

/// Changes sharing a position but not an idempotency key are distinct, and each is deduped.
pub async fn same_position_distinct_keys_are_kept(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    let at = |table: &str| {
        let mut c = change("src", 7, 1);
        c.table = table.into();
        c
    };
    assert_eq!(
        log.append(&lease(1), 0, vec![at("a"), at("b")])
            .await
            .unwrap(),
        range(0, 2)
    );
    assert_eq!(
        log.append(&lease(1), 0, vec![at("a"), at("b")])
            .await
            .unwrap(),
        range(2, 2)
    );
    assert_eq!(
        log.append(&lease(1), 0, vec![at("b"), at("c")])
            .await
            .unwrap(),
        range(2, 3)
    );
    let tail = log.read(0, Offset(2), 10).await.unwrap();
    assert_eq!(tail[0].change.table, "c");
}

/// Writer B may append a position writer A already appended.
pub async fn dedupe_is_per_writer(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease_for("reader:src", 1), 0, batch(3, 1))
        .await
        .unwrap();
    assert_eq!(
        log.append(&lease_for("backfill:bf-1", 1), 0, batch(3, 1))
            .await
            .unwrap(),
        range(3, 6)
    );
}

/// A writer may append a position to one partition that it already appended to another.
pub async fn dedupe_is_per_partition(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(2).await;
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    assert_eq!(
        log.append(&lease(1), 1, batch(3, 1)).await.unwrap(),
        range(0, 3)
    );
}

/// A group that has committed joins at its committed offset; joining changes nothing.
pub async fn join_returns_existing_commit(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(10, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    log.commit(&g, &consumer(1), 0, Offset(7)).await.unwrap();
    assert_eq!(log.join(&g, &consumer(1), 0).await.unwrap(), Offset(7));
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(7)));
    // A later commit still applies, and a regression is still refused.
    log.commit(&g, &consumer(1), 0, Offset(9)).await.unwrap();
    assert_eq!(log.join(&g, &consumer(2), 0).await.unwrap(), Offset(9));
    assert!(matches!(
        log.commit(&g, &consumer(2), 0, Offset(8)).await,
        Err(LogError::CommitRegression { .. })
    ));
}

/// A fresh group on an untrimmed log joins at 0, and the join is a commit.
pub async fn join_fresh_group_on_untrimmed_log_starts_at_zero(
    make: impl AsyncFn(u32) -> Arc<dyn LogStore>,
) {
    let log = make(2).await;
    log.append(&lease(1), 1, batch(3, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    assert_eq!(log.join(&g, &consumer(1), 1).await.unwrap(), Offset(0));
    assert_eq!(log.committed(&g, 1).await.unwrap(), Some(Offset(0)));
    // Other partitions are untouched.
    assert_eq!(log.committed(&g, 0).await.unwrap(), None);
    assert_eq!(log.join(&g, &consumer(1), 0).await.unwrap(), Offset(0));
}

/// `join` is fenced like `commit`: a lower epoch than the stored one is refused.
pub async fn join_is_fenced_like_commit(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    log.commit(&g, &consumer(5), 0, Offset(2)).await.unwrap();
    match log.join(&g, &consumer(4), 0).await {
        Err(LogError::ConsumerFenced {
            group,
            partition: 0,
            member,
            epoch: 4,
            current: 5,
        }) => {
            assert_eq!(group, "g");
            assert_eq!(member, "m1");
        }
        other => panic!("expected ConsumerFenced, got {other:?}"),
    }
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(2)));
    assert_eq!(log.join(&g, &consumer(5), 0).await.unwrap(), Offset(2));
}

fn member(name: &str, epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: name.into(),
        epoch,
    }
}

/// `claim` records its epoch also for a group that has committed (where `join` records nothing),
/// so an older owner's next commit is fenced before the new owner first commits. The committed
/// offset is unchanged, and claiming again with the same epoch is fine.
pub async fn claim_records_epoch_for_committed_group(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(2).await;
    log.append(&lease(1), 0, batch(5, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    log.commit(&g, &member("a", 5), 0, Offset(2)).await.unwrap();
    assert_eq!(log.claim(&g, &member("b", 7), 0).await.unwrap(), Offset(2));
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(2)));
    match log.commit(&g, &member("a", 6), 0, Offset(3)).await {
        Err(LogError::ConsumerFenced {
            partition: 0,
            epoch: 6,
            current: 7,
            ..
        }) => {}
        other => panic!("expected ConsumerFenced, got {other:?}"),
    }
    assert!(matches!(
        log.join(&g, &member("a", 6), 0).await,
        Err(LogError::ConsumerFenced { current: 7, .. })
    ));
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(2)));
    // The new owner commits and claims again at its epoch.
    log.commit(&g, &member("b", 7), 0, Offset(4)).await.unwrap();
    assert_eq!(log.claim(&g, &member("b", 7), 0).await.unwrap(), Offset(4));
    // Other partitions are untouched: the old epoch still commits there.
    log.commit(&g, &member("a", 5), 1, Offset(0)).await.unwrap();
}

/// A claim with an epoch below the stored one is `ConsumerFenced` and records nothing: the
/// stored epoch still fences lower ones, and still admits itself.
pub async fn claim_with_lower_epoch_is_fenced_and_records_nothing(
    make: impl AsyncFn(u32) -> Arc<dyn LogStore>,
) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    assert_eq!(log.claim(&g, &member("b", 7), 0).await.unwrap(), Offset(0));
    match log.claim(&g, &member("a", 6), 0).await {
        Err(LogError::ConsumerFenced {
            group,
            partition: 0,
            member,
            epoch: 6,
            current: 7,
        }) => {
            assert_eq!(group, "g");
            assert_eq!(member, "a");
        }
        other => panic!("expected ConsumerFenced, got {other:?}"),
    }
    assert!(matches!(
        log.commit(&g, &member("a", 6), 0, Offset(1)).await,
        Err(LogError::ConsumerFenced { current: 7, .. })
    ));
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(0)));
    log.commit(&g, &member("b", 7), 0, Offset(1)).await.unwrap();
    // A claim on an unknown partition is refused like a join.
    assert!(matches!(
        log.claim(&g, &member("b", 7), 9).await,
        Err(LogError::NoSuchPartition(9))
    ));
}

/// No group has a floor before one is raised (raising arrives with retention).
pub async fn floor_is_none_until_raised(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    let g = ConsumerGroup("g".into());
    assert_eq!(log.floor(&g, 0).await.unwrap(), None);
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    log.join(&g, &consumer(1), 0).await.unwrap();
    log.commit(&g, &consumer(1), 0, Offset(3)).await.unwrap();
    assert_eq!(log.floor(&g, 0).await.unwrap(), None);
}

/// Trim the view's `partition` to `to` (a batch boundary): commit a helper group there, the only
/// group besides the check's own, and trim everything it allows from the view's physical
/// partition (the one partition with that index outside the shared range).
async fn trim_to<R: LogRetention + ?Sized>(
    root: &R,
    log: &dyn LogStore,
    partition: u32,
    to: Offset,
) {
    let helper = ConsumerGroup("trim-helper".into());
    log.join(&helper, &consumer(1), partition).await.unwrap();
    log.commit(&helper, &consumer(1), partition, to)
        .await
        .unwrap();
    let usage = root.usage().await.unwrap();
    let mut own = usage
        .partitions
        .iter()
        .filter(|p| p.namespace != SHARED_NAMESPACE && p.partition == partition);
    let physical = own.next().expect("the view's namespace exists").physical;
    assert!(
        own.next().is_none(),
        "one namespace besides the shared range"
    );
    let trimmed = root
        .trim(physical, Duration::ZERO, u32::MAX, None)
        .await
        .unwrap()
        .expect("no other process holds the trim lock");
    assert_eq!(trimmed.start, to, "{trimmed:?}");
}

/// A fresh group joins at the log start, not at 0, and is committed there.
pub async fn join_fresh_group_starts_at_log_start<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    log.append(&lease(1), 0, batch(4, 1)).await.unwrap();
    log.append(&lease(1), 0, batch(6, 10)).await.unwrap();
    trim_to(&*root, &*log, 0, Offset(4)).await;
    let g = ConsumerGroup("g".into());
    assert_eq!(log.join(&g, &consumer(1), 0).await.unwrap(), Offset(4));
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(4)));
    let read = log.read(0, Offset(4), 1).await.unwrap();
    assert_eq!(read[0].offset, Offset(4));
}

/// A fresh group's claim, like its join, starts at the log start and is committed there; it
/// records the claim's epoch.
pub async fn claim_fresh_group_starts_at_log_start<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    log.append(&lease(1), 0, batch(4, 1)).await.unwrap();
    log.append(&lease(1), 0, batch(6, 10)).await.unwrap();
    trim_to(&*root, &*log, 0, Offset(4)).await;
    let g = ConsumerGroup("g".into());
    assert_eq!(log.claim(&g, &consumer(3), 0).await.unwrap(), Offset(4));
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(4)));
    assert!(matches!(
        log.commit(&g, &consumer(2), 0, Offset(5)).await,
        Err(LogError::ConsumerFenced { current: 3, .. })
    ));
    let read = log.read(0, Offset(4), 1).await.unwrap();
    assert_eq!(read[0].offset, Offset(4));
}

/// A read below the log start is `Truncated`; a read at it returns what is retained.
pub async fn read_below_start_is_truncated<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
) {
    let (root, log) = make(2).await;
    let p = 1;
    log.append(&lease(1), p, batch(4, 1)).await.unwrap();
    let written = batch(6, 10);
    log.append(&lease(1), p, written.clone()).await.unwrap();
    trim_to(&*root, &*log, p, Offset(4)).await;
    for max in [1, 10] {
        match log.read(p, Offset(2), max).await {
            Err(LogError::Truncated {
                partition: 1,
                offset: 2,
                start: 4,
            }) => {}
            other => panic!("expected Truncated, got {other:?}"),
        }
    }
    let error = log.read(p, Offset(0), 10).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "offset 0 of partition 1 was trimmed; the log starts at 4"
    );
    let got = log.read(p, Offset(4), 10).await.unwrap();
    assert_eq!(
        got.iter().map(|e| e.offset.0).collect::<Vec<_>>(),
        (4..10).collect::<Vec<_>>()
    );
    assert_eq!(got[0].change, written[0]);
    assert_eq!(log.end(p).await.unwrap(), Offset(10));
    // Appends continue after a trim.
    assert_eq!(
        log.append(&lease(1), p, batch(1, 20)).await.unwrap(),
        range(10, 11)
    );
}

/// A partition trimmed to its end is `Truncated` below the end and empty at it.
pub async fn read_of_fully_trimmed_partition_is_truncated<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    log.append(&lease(1), 0, batch(2, 10)).await.unwrap();
    let end = log.end(0).await.unwrap();
    trim_to(&*root, &*log, 0, end).await;
    match log.read(0, Offset(0), 1).await {
        Err(LogError::Truncated {
            partition: 0,
            offset: 0,
            start,
        }) => assert_eq!(start, end.0),
        other => panic!("expected Truncated, got {other:?}"),
    }
    assert!(log.read(0, end, 1).await.unwrap().is_empty());
    assert!(matches!(
        log.read(0, Offset(end.0 + 1), 1).await,
        Err(LogError::OffsetOutOfRange { .. })
    ));
    let g = ConsumerGroup("g".into());
    assert_eq!(log.join(&g, &consumer(1), 0).await.unwrap(), end);
}

/// The physical partition behind the view's logical partition `partition` (the one partition with
/// that index outside the shared range), and its log start.
async fn own<R: LogRetention + ?Sized>(root: &R, partition: u32) -> (u32, Offset) {
    let usage = root.usage().await.unwrap();
    let mut own = usage
        .partitions
        .iter()
        .filter(|p| p.namespace != SHARED_NAMESPACE && p.partition == partition);
    let found = own.next().expect("the view's namespace exists");
    assert!(
        own.next().is_none(),
        "one namespace besides the shared range"
    );
    (found.physical, found.start)
}

/// Whether `group` has a consumer row in `partition` (`committed` reads it).
async fn has_row(log: &dyn LogStore, group: &ConsumerGroup, partition: u32) -> bool {
    log.committed(group, partition).await.unwrap().is_some()
}

/// A group that joined at `from` holds everything from there: trims of what every other group
/// read stop at it.
pub async fn join_at_holds_from<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
) {
    let (root, log) = make(2).await;
    for lsn in 1..=6 {
        log.append(&lease(1), 1, batch(1, lsn)).await.unwrap();
    }
    let g = ConsumerGroup("g".into());
    let from = Offset(2);
    assert_eq!(log.join_at(&g, &consumer(1), 1, from).await.unwrap(), from);
    assert_eq!(log.committed(&g, 1).await.unwrap(), Some(from));
    let end = log.end(1).await.unwrap();
    let helper = ConsumerGroup("helper".into());
    log.commit(&helper, &consumer(1), 1, end).await.unwrap();
    let (physical, _) = own(&*root, 1).await;
    root.trim(physical, Duration::ZERO, u32::MAX, None)
        .await
        .unwrap()
        .expect("no other process holds the trim lock");
    assert_eq!(own(&*root, 1).await.1, from);
    let read = log.read(1, from, 10).await.unwrap();
    assert_eq!(read[0].offset, from);
    // The start, the end and the offset before them: the bounds are inclusive.
    let at_end = ConsumerGroup("at-end".into());
    assert_eq!(
        log.join_at(&at_end, &consumer(1), 1, end).await.unwrap(),
        end
    );
    let past = ConsumerGroup("past".into());
    assert!(matches!(
        log.join_at(&past, &consumer(1), 1, Offset(end.0 + 1)).await,
        Err(LogError::OffsetOutOfRange {
            partition: 1,
            offset: 7
        })
    ));
    assert!(!has_row(&*log, &past, 1).await);
    assert!(matches!(
        log.join_at(&past, &consumer(1), 2, Offset(0)).await,
        Err(LogError::NoSuchPartition(2))
    ));
}

/// Joining below the log start is `Truncated`, naming the offset and the start, and leaves no
/// row.
pub async fn join_at_below_start_is_truncated_and_writes_nothing<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    log.append(&lease(1), 0, batch(4, 1)).await.unwrap();
    log.append(&lease(1), 0, batch(6, 10)).await.unwrap();
    trim_to(&*root, &*log, 0, Offset(4)).await;
    let g = ConsumerGroup("g".into());
    match log.join_at(&g, &consumer(1), 0, Offset(3)).await {
        Err(LogError::Truncated {
            partition: 0,
            offset: 3,
            start: 4,
        }) => {}
        other => panic!("expected Truncated, got {other:?}"),
    }
    assert!(!has_row(&*log, &g, 0).await);
    assert!(
        root.usage()
            .await
            .unwrap()
            .groups
            .iter()
            .all(|u| u.group != "g")
    );
    assert_eq!(
        log.join_at(&g, &consumer(1), 0, Offset(4)).await.unwrap(),
        Offset(4)
    );
}

/// A group that has a row keeps it: `join_at` returns the stored offset whatever `at` is (even a
/// trimmed one), records nothing, and is fenced like `join`.
pub async fn join_at_returns_an_existing_commit<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    log.append(&lease(1), 0, batch(4, 1)).await.unwrap();
    log.append(&lease(1), 0, batch(6, 10)).await.unwrap();
    trim_to(&*root, &*log, 0, Offset(4)).await;
    let g = ConsumerGroup("g".into());
    log.commit(&g, &consumer(5), 0, Offset(7)).await.unwrap();
    for at in [0, 5, 9, 99] {
        let joined = log.join_at(&g, &consumer(6), 0, Offset(at)).await.unwrap();
        assert_eq!(joined, Offset(7), "at {at}");
    }
    assert!(matches!(
        log.join_at(&g, &consumer(4), 0, Offset(7)).await,
        Err(LogError::ConsumerFenced {
            partition: 0,
            epoch: 4,
            current: 5,
            ..
        })
    ));
    // Epoch 6 was not recorded: 5 still commits.
    log.commit(&g, &consumer(5), 0, Offset(8)).await.unwrap();
}

/// How long one round of a race may take; a deadlock runs out of it.
const RACE: Duration = Duration::from_secs(30);

/// 100 rounds of a trim that may delete `from` racing a `join_at(from)`: either the trim won
/// (`Truncated`, no row) or the join did (a row at `from`, and the log starts at or below it).
/// Never a row whose offset is gone.
pub async fn join_at_races_trim<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
) {
    let (root, log) = make(1).await;
    let helper = ConsumerGroup("helper".into());
    log.append(&lease(1), 0, batch(1, 1)).await.unwrap();
    let (physical, _) = own(&*root, 0).await;
    for round in 0..100u64 {
        let from = Offset(round);
        let next = Offset(round + 1);
        assert_eq!(own(&*root, 0).await.1, from, "round {round}");
        log.append(&lease(1), 0, batch(1, round + 2)).await.unwrap();
        log.commit(&helper, &consumer(1), 0, next).await.unwrap();
        let g = ConsumerGroup(format!("g{round}"));
        // Alternate which side starts, by up to a few scheduler turns.
        let (trim_after, join_after) = match round % 2 {
            0 => (round % 7, 0),
            _ => (0, round % 7),
        };
        let trim = async {
            yields(trim_after).await;
            root.trim(physical, Duration::ZERO, u32::MAX, None).await
        };
        let who = consumer(1);
        let join = async {
            yields(join_after).await;
            log.join_at(&g, &who, 0, from).await
        };
        let (trimmed, joined) = tokio::time::timeout(RACE, async { tokio::join!(trim, join) })
            .await
            .expect("no deadlock");
        trimmed.unwrap().expect("no other trim");
        let start = own(&*root, 0).await.1;
        let committed = log.committed(&g, 0).await.unwrap();
        match joined {
            Ok(at) => {
                assert_eq!((at, committed), (from, Some(from)), "round {round}");
                assert!(start <= from, "round {round}: trimmed to {start:?}");
                assert_eq!(log.read(0, from, 1).await.unwrap()[0].offset, from);
                log.commit(&g, &consumer(1), 0, next).await.unwrap();
                root.trim(physical, Duration::ZERO, u32::MAX, None)
                    .await
                    .unwrap();
            }
            Err(LogError::Truncated {
                offset, start: s, ..
            }) => {
                assert_eq!((offset, s), (from.0, next.0), "round {round}");
                assert_eq!((start, committed), (next, None), "round {round}");
            }
            Err(e) => panic!("round {round}: {e}"),
        }
        // Rows of earlier rounds would hold the next one's trim.
        root.forget_group(&g.0, ForgetBy::Grace).await.unwrap();
    }
}

async fn yields(n: u64) {
    for _ in 0..n {
        tokio::task::yield_now().await;
    }
}

/// `claim_existing` on a group with no row is `None` and leaves none; on a row it is `claim`:
/// the epoch and member are recorded, the offset kept, a lower epoch fenced.
pub async fn claim_existing_without_a_row_writes_nothing(
    make: impl AsyncFn(u32) -> Arc<dyn LogStore>,
) {
    let log = make(2).await;
    log.append(&lease(1), 0, batch(5, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    assert_eq!(
        log.claim_existing(&g, &member("a", 9), 0).await.unwrap(),
        None
    );
    assert!(!has_row(&*log, &g, 0).await);
    // Epoch 9 was not recorded either: a lower one starts the group.
    log.join_at(&g, &member("a", 3), 0, Offset(2))
        .await
        .unwrap();
    assert_eq!(
        log.claim_existing(&g, &member("b", 7), 0).await.unwrap(),
        Some(Offset(2))
    );
    assert!(matches!(
        log.commit(&g, &member("a", 6), 0, Offset(3)).await,
        Err(LogError::ConsumerFenced { current: 7, .. })
    ));
    match log.claim_existing(&g, &member("a", 6), 0).await {
        Err(LogError::ConsumerFenced {
            group,
            partition: 0,
            member,
            epoch: 6,
            current: 7,
        }) => assert_eq!((group.as_str(), member.as_str()), ("g", "a")),
        other => panic!("expected ConsumerFenced, got {other:?}"),
    }
    log.commit(&g, &member("b", 7), 0, Offset(4)).await.unwrap();
    assert_eq!(
        log.claim_existing(&g, &member("b", 7), 0).await.unwrap(),
        Some(Offset(4))
    );
    assert_eq!(
        log.claim_existing(&g, &member("b", 7), 1).await.unwrap(),
        None
    );
    assert!(matches!(
        log.claim_existing(&g, &member("b", 7), 9).await,
        Err(LogError::NoSuchPartition(9))
    ));
}

/// `commit_existing` of a group with no row is `GroupMissing` and leaves none, also after its row
/// was there and was deleted.
pub async fn commit_existing_without_a_row_writes_nothing<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
) {
    let missing = |result: Result<(), LogError>, partition| match result {
        Err(LogError::GroupMissing {
            group,
            partition: p,
        }) => assert_eq!((group.as_str(), p), ("g", partition)),
        other => panic!("expected GroupMissing, got {other:?}"),
    };
    let (root, log) = make(2).await;
    log.append(&lease(1), 0, batch(5, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    missing(
        log.commit_existing(&g, &member("a", 9), 0, Offset(2)).await,
        0,
    );
    // Also where the offset is past the end: the missing row is the reason.
    missing(
        log.commit_existing(&g, &member("a", 9), 0, Offset(99))
            .await,
        0,
    );
    assert!(!has_row(&*log, &g, 0).await);
    // Epoch 9 was not recorded either: a lower one starts the group, and commits.
    log.join_at(&g, &member("a", 3), 0, Offset(1))
        .await
        .unwrap();
    log.commit_existing(&g, &member("a", 3), 0, Offset(2))
        .await
        .unwrap();
    // A row in another partition is not this one's.
    missing(
        log.commit_existing(&g, &member("a", 3), 1, Offset(0)).await,
        1,
    );
    root.forget_group("g", ForgetBy::Grace).await.unwrap();
    missing(
        log.commit_existing(&g, &member("a", 3), 0, Offset(3)).await,
        0,
    );
    assert!(!has_row(&*log, &g, 0).await);
}

/// On a row, `commit_existing` is `commit`: it moves the offset and records the epoch, an equal
/// offset is fine, and the same commits are refused, leaving the row as it was.
pub async fn commit_existing_is_a_commit_on_a_row(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(5, 1)).await.unwrap();
    let g = ConsumerGroup("g".into());
    log.join_at(&g, &member("a", 1), 0, Offset(1))
        .await
        .unwrap();
    for at in [3, 3] {
        log.commit_existing(&g, &member("b", 7), 0, Offset(at))
            .await
            .unwrap();
        assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(at)));
    }
    // Epoch 7 was recorded, and fencing is checked before the offset.
    for at in [2, 4, 99] {
        match log
            .commit_existing(&g, &member("a", 6), 0, Offset(at))
            .await
        {
            Err(LogError::ConsumerFenced {
                group,
                partition: 0,
                member,
                epoch: 6,
                current: 7,
            }) => assert_eq!((group.as_str(), member.as_str()), ("g", "a")),
            other => panic!("expected ConsumerFenced, got {other:?}"),
        }
    }
    assert!(matches!(
        log.commit_existing(&g, &member("b", 7), 0, Offset(2)).await,
        Err(LogError::CommitRegression {
            committed: 3,
            next: 2,
            ..
        })
    ));
    assert!(matches!(
        log.commit_existing(&g, &member("b", 8), 0, Offset(6)).await,
        Err(LogError::OffsetOutOfRange {
            partition: 0,
            offset: 6
        })
    ));
    assert!(matches!(
        log.commit_existing(&g, &member("b", 7), 9, Offset(0)).await,
        Err(LogError::NoSuchPartition(9))
    ));
    // The refused commit of epoch 8 recorded nothing.
    log.commit_existing(&g, &member("b", 7), 0, Offset(5))
        .await
        .unwrap();
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(5)));
}

/// `first_offset_at` is the first batch, in offset order, appended at or after a time; the end
/// when none is. `set_time(root, physical, start, at)` changes the append time of the batch
/// starting at `start`.
pub async fn first_offset_at_finds_batch_by_append_time<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(2).await;
    for t in [0, 1, i64::MAX] {
        assert_eq!(log.first_offset_at(1, t).await.unwrap(), Offset(0));
    }
    log.append(&lease(1), 1, batch(3, 1)).await.unwrap();
    log.append(&lease(1), 1, batch(2, 10)).await.unwrap();
    log.append(&lease(1), 1, batch(1, 20)).await.unwrap();
    let (physical, _) = own(&*root, 1).await;
    let t = 1_700_000_000_000_000;
    // The third batch's append began before the second's: times overlap out of offset order.
    for (start, at) in [(0, t + 1), (3, t + 30), (5, t + 20)] {
        set_time(&root, physical, Offset(start), at).await;
    }
    for (at, want) in [
        (i64::MIN, 0),
        (t + 1, 0),
        (t + 2, 3),
        (t + 20, 3),
        (t + 30, 3),
        (t + 31, 6),
        (i64::MAX, 6),
    ] {
        let got = log.first_offset_at(1, at).await.unwrap();
        assert_eq!(got, Offset(want), "at {at}");
    }
    assert_eq!(log.first_offset_at(0, t).await.unwrap(), Offset(0));
    assert!(matches!(
        log.first_offset_at(2, t).await,
        Err(LogError::NoSuchPartition(2))
    ));
    // Only retained batches count.
    trim_to(&*root, &*log, 1, Offset(3)).await;
    assert_eq!(log.first_offset_at(1, t).await.unwrap(), Offset(3));
}

/// `oldest` is the log start with the append time of the batch there, not the earliest time
/// retained; no time when nothing is retained. `set_time` as in
/// [`first_offset_at_finds_batch_by_append_time`].
pub async fn oldest_is_the_log_start_and_its_append_time<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let oldest = |start, append_us| (Offset(start), append_us);
    let read = |oldest: OldestRetained| (oldest.start, oldest.append_us);
    let (root, log) = make(2).await;
    assert_eq!(read(log.oldest(1).await.unwrap()), oldest(0, None));
    log.append(&lease(1), 1, batch(3, 1)).await.unwrap();
    log.append(&lease(1), 1, batch(2, 10)).await.unwrap();
    log.append(&lease(1), 1, batch(1, 20)).await.unwrap();
    let (physical, _) = own(&*root, 1).await;
    let t = 1_700_000_000_000_000;
    // The third batch's append began before the second's: times overlap out of offset order.
    for (start, at) in [(0, t + 1), (3, t + 30), (5, t + 20)] {
        set_time(&root, physical, Offset(start), at).await;
    }
    assert_eq!(read(log.oldest(1).await.unwrap()), oldest(0, Some(t + 1)));
    assert_eq!(read(log.oldest(0).await.unwrap()), oldest(0, None));
    trim_to(&*root, &*log, 1, Offset(3)).await;
    assert_eq!(read(log.oldest(1).await.unwrap()), oldest(3, Some(t + 30)));
    trim_to(&*root, &*log, 1, Offset(6)).await;
    assert_eq!(read(log.oldest(1).await.unwrap()), oldest(6, None));
    assert_eq!(read(log.oldest(0).await.unwrap()), oldest(0, None));
    assert!(matches!(
        log.oldest(2).await,
        Err(LogError::NoSuchPartition(2))
    ));
}

/// Run every check that trims (`LogRetention::trim`).
pub async fn run_trimmed<R: LogRetention>(make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>)) {
    join_fresh_group_starts_at_log_start(&make).await;
    claim_fresh_group_starts_at_log_start(&make).await;
    read_below_start_is_truncated(&make).await;
    read_of_fully_trimmed_partition_is_truncated(&make).await;
    join_at_holds_from(&make).await;
    join_at_below_start_is_truncated_and_writes_nothing(&make).await;
    join_at_returns_an_existing_commit(&make).await;
    join_at_races_trim(&make).await;
    commit_existing_without_a_row_writes_nothing(&make).await;
}

/// Run every check against fresh stores built by `make(partitions).await` (async so SQL
/// backends can connect and migrate per store).
pub async fn run_all(make: impl AsyncFn(u32) -> Arc<dyn LogStore>) {
    append_assigns_contiguous_offsets(&make).await;
    empty_append_consumes_nothing(&make).await;
    empty_append_fences_lower_epochs(&make).await;
    read_returns_in_order_and_respects_max(&make).await;
    read_past_end_errors(&make).await;
    partitions_are_independent(&make).await;
    bad_partition_errors(&make).await;
    stale_epoch_is_fenced(&make).await;
    fencing_spans_partitions(&make).await;
    writers_fence_independently(&make).await;
    commit_roundtrip(&make).await;
    end_tracks_appends(&make).await;
    wait_for_returns_true_when_data_exists(&make).await;
    wait_for_wakes_on_append(&make).await;
    wait_for_times_out(&make).await;
    stale_consumer_is_fenced(&make).await;
    commit_cannot_regress(&make).await;
    commit_past_end_errors(&make).await;
    read_empty_partition_from_zero_is_empty(&make).await;
    read_max_zero_is_empty(&make).await;
    reappending_same_batch_appends_nothing(&make).await;
    partial_replay_appends_only_new(&make).await;
    same_position_distinct_keys_are_kept(&make).await;
    dedupe_is_per_writer(&make).await;
    dedupe_is_per_partition(&make).await;
    join_returns_existing_commit(&make).await;
    join_fresh_group_on_untrimmed_log_starts_at_zero(&make).await;
    join_is_fenced_like_commit(&make).await;
    claim_records_epoch_for_committed_group(&make).await;
    claim_with_lower_epoch_is_fenced_and_records_nothing(&make).await;
    floor_is_none_until_raised(&make).await;
    claim_existing_without_a_row_writes_nothing(&make).await;
    commit_existing_is_a_commit_on_a_row(&make).await;
}
