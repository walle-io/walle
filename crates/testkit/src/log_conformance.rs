//! Behaviour every `LogStore` must have. Call `run_all` from a backend's tests.

use std::sync::Arc;
use std::time::{Duration, Instant};

use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogError, LogStore, Offset, OffsetRange, WriterLease,
};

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

pub async fn append_assigns_contiguous_offsets<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn empty_append_consumes_nothing<L: LogStore>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(2, 1)).await.unwrap();
    assert_eq!(log.append(&lease(1), 0, vec![]).await.unwrap(), range(2, 2));
    assert_eq!(
        log.append(&lease(1), 0, batch(1, 5)).await.unwrap(),
        range(2, 3)
    );
}

/// An empty append records the writer's epoch, and is fenced like any other append.
pub async fn empty_append_fences_lower_epochs<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn read_returns_in_order_and_respects_max<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn read_past_end_errors<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn partitions_are_independent<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn bad_partition_errors<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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
}

pub async fn stale_epoch_is_fenced<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn commit_roundtrip<L: LogStore>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    let (g1, g2) = (ConsumerGroup("g1".into()), ConsumerGroup("g2".into()));
    assert_eq!(log.committed(&g1, 0).await.unwrap(), None);
    log.commit(&g1, &consumer(1), 0, Offset(3)).await.unwrap();
    assert_eq!(log.committed(&g1, 0).await.unwrap(), Some(Offset(3)));
    assert_eq!(log.committed(&g2, 0).await.unwrap(), None);
}

pub async fn end_tracks_appends<L: LogStore>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    assert_eq!(log.end(0).await.unwrap(), Offset(0));
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    assert_eq!(log.end(0).await.unwrap(), Offset(3));
    log.append(&lease(1), 0, batch(2, 10)).await.unwrap();
    assert_eq!(log.end(0).await.unwrap(), Offset(5));
}

pub async fn wait_for_returns_true_when_data_exists<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn wait_for_wakes_on_append<L: LogStore + 'static>(make: impl AsyncFn(u32) -> L) {
    let log = Arc::new(make(1).await);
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

pub async fn wait_for_times_out<L: LogStore>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    let started = Instant::now();
    assert!(
        !log.wait_for(0, Offset(0), Duration::from_millis(100))
            .await
            .unwrap()
    );
    assert!(started.elapsed() >= Duration::from_millis(90));
}

pub async fn stale_consumer_is_fenced<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn commit_cannot_regress<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn commit_past_end_errors<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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

pub async fn read_empty_partition_from_zero_is_empty<L: LogStore>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    assert!(log.read(0, Offset(0), 10).await.unwrap().is_empty());
}

pub async fn read_max_zero_is_empty<L: LogStore>(make: impl AsyncFn(u32) -> L) {
    let log = make(1).await;
    log.append(&lease(1), 0, batch(2, 1)).await.unwrap();
    assert!(log.read(0, Offset(0), 0).await.unwrap().is_empty());
}

/// Fencing is per writer across all partitions, not per partition.
pub async fn fencing_spans_partitions<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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
pub async fn writers_fence_independently<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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
pub async fn reappending_same_batch_appends_nothing<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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
pub async fn partial_replay_appends_only_new<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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
pub async fn same_position_distinct_keys_are_kept<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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
pub async fn dedupe_is_per_writer<L: LogStore>(make: impl AsyncFn(u32) -> L) {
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
pub async fn dedupe_is_per_partition<L: LogStore>(make: impl AsyncFn(u32) -> L) {
    let log = make(2).await;
    log.append(&lease(1), 0, batch(3, 1)).await.unwrap();
    assert_eq!(
        log.append(&lease(1), 1, batch(3, 1)).await.unwrap(),
        range(0, 3)
    );
}

/// Run every check against fresh stores built by `make(partitions).await` (async so SQL
/// backends can connect and migrate per store).
pub async fn run_all<L: LogStore + 'static>(make: impl AsyncFn(u32) -> L) {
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
}
