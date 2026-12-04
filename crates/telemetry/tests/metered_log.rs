//! `MeteredLog` records append and commit timings and the appended-change count.

use std::sync::Arc;

use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_telemetry::testing::MetricsCapture;
use walle_telemetry::{LogMetrics, MeteredLog};
use walle_testkit::{MemoryLog, change};

fn writer() -> WriterLease {
    WriterLease {
        writer: "reader:s".into(),
        epoch: 1,
    }
}

#[tokio::test]
async fn metered_log_times_append_and_commit() {
    let capture = MetricsCapture::new();
    let log = MeteredLog::new(
        Arc::new(MemoryLog::new(1)),
        "s",
        LogMetrics::new(&capture.meter()),
    );

    let batch = (0..3).map(|i| change("s", 10 + i, i as i64)).collect();
    let range = log.append(&writer(), 0, batch).await.unwrap();
    assert_eq!((range.start, range.end), (Offset(0), Offset(3)));

    let group = ConsumerGroup("g".into());
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    log.commit(&group, &lease, 0, Offset(3)).await.unwrap();
    // Delegated methods are not recorded.
    assert_eq!(log.end(0).await.unwrap(), Offset(3));
    assert_eq!(log.committed(&group, 0).await.unwrap(), Some(Offset(3)));

    let snapshot = capture.collect().await;
    let ok = [("outcome", "ok"), ("namespace", "s")];
    assert_eq!(
        snapshot.histogram_count("walle.log.append.duration", &ok),
        Some(1)
    );
    assert_eq!(
        snapshot.histogram_count("walle.log.commit.duration", &ok),
        Some(1)
    );
    assert_eq!(
        snapshot.counter("walle.log.append.changes", &[("namespace", "s")]),
        Some(3.0)
    );
}

#[tokio::test]
async fn replayed_changes_are_not_counted_and_errors_are_labelled() {
    let capture = MetricsCapture::new();
    let log = MeteredLog::new(
        Arc::new(MemoryLog::new(1)),
        "s",
        LogMetrics::new(&capture.meter()),
    );
    let batch: Vec<_> = (0..3).map(|i| change("s", 10 + i, i as i64)).collect();
    log.append(&writer(), 0, batch.clone()).await.unwrap();
    // A reader restart replays the same changes: all skipped.
    let replay = log.append(&writer(), 0, batch).await.unwrap();
    assert_eq!(replay.start, replay.end);
    // One more new change after the replayed ones.
    log.append(&writer(), 0, vec![change("s", 20, 9)])
        .await
        .unwrap();
    // A fenced writer fails.
    let stale = WriterLease {
        epoch: 0,
        ..writer()
    };
    assert!(
        log.append(&stale, 0, vec![change("s", 30, 1)])
            .await
            .is_err()
    );

    let snapshot = capture.collect().await;
    assert_eq!(snapshot.counter("walle.log.append.changes", &[]), Some(4.0));
    assert_eq!(
        snapshot.histogram_count("walle.log.append.duration", &[("outcome", "ok")]),
        Some(3)
    );
    assert_eq!(
        snapshot.histogram_count(
            "walle.log.append.duration",
            &[("outcome", "error"), ("namespace", "s")]
        ),
        Some(1)
    );
}

#[tokio::test]
async fn visible_latency_recorded_once_per_append() {
    let capture = MetricsCapture::new();
    let log = MeteredLog::new(
        Arc::new(MemoryLog::new(1)),
        "s",
        LogMetrics::new(&capture.meter()),
    );
    let batch = (0..3).map(|i| change("s", 10 + i, i as i64)).collect();
    log.append(&writer(), 0, batch).await.unwrap();

    // The append's last offset (2) has not been returned yet.
    log.read(0, Offset(0), 2).await.unwrap();
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.histogram_count("walle.log.visible.latency", &[]),
        None
    );

    log.read(0, Offset(0), 3).await.unwrap();
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.histogram_count("walle.log.visible.latency", &[("namespace", "s")]),
        Some(1)
    );

    log.read(0, Offset(0), 3).await.unwrap();
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.histogram_count("walle.log.visible.latency", &[("namespace", "s")]),
        Some(1)
    );
}

/// A metered view reports its view's shared end, not the trait's default.
#[tokio::test]
async fn metered_view_delegates_the_shared_end() {
    let capture = MetricsCapture::new();
    let log = MemoryLog::with_shared(1, vec![(0, change("s", 1, 1)), (0, change("s", 2, 2))]);
    let view = walle_core::log::LogNamespaces::open(&log, &walle_core::SourceId::from("s"))
        .await
        .unwrap();
    let metered = MeteredLog::new(view, "s", LogMetrics::new(&capture.meter()));
    assert_eq!(metered.shared_end(0).await.unwrap(), Offset(2));
}
