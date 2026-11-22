//! Behaviour every `LogStore` must have. Call `run_all` from a backend's tests.

use walle_core::log::{ConsumerGroup, LogError, LogStore, Offset, OffsetRange, WriterLease};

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
        log.commit(&g, 2, Offset(0)).await,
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
    let (g1, g2) = (ConsumerGroup("g1".into()), ConsumerGroup("g2".into()));
    assert_eq!(log.committed(&g1, 0).await.unwrap(), None);
    log.commit(&g1, 0, Offset(3)).await.unwrap();
    assert_eq!(log.committed(&g1, 0).await.unwrap(), Some(Offset(3)));
    assert_eq!(log.committed(&g2, 0).await.unwrap(), None);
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

/// Run every check against fresh stores built by `make(partitions).await` (async so SQL
/// backends can connect and migrate per store).
pub async fn run_all<L: LogStore>(make: impl AsyncFn(u32) -> L) {
    append_assigns_contiguous_offsets(&make).await;
    empty_append_consumes_nothing(&make).await;
    read_returns_in_order_and_respects_max(&make).await;
    read_past_end_errors(&make).await;
    partitions_are_independent(&make).await;
    bad_partition_errors(&make).await;
    stale_epoch_is_fenced(&make).await;
    fencing_spans_partitions(&make).await;
    writers_fence_independently(&make).await;
    commit_roundtrip(&make).await;
}
