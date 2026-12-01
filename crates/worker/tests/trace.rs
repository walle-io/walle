//! The worker delivers each batch in a `walle.deliver` span continuing its changes' traces.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use opentelemetry::trace::TraceId;
use tokio_util::sync::CancellationToken;
use walle_core::Change;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, WriterLease};
use walle_core::sink::{BatchOutcome, Sink};
use walle_telemetry::testing::TraceCapture;
use walle_telemetry::trace::current_traceparent;
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry, change};
use walle_worker::{Worker, WorkerConfig};

const TRACE_A: &str = "0af7651916cd43dd8448eb211c80319c";
const TRACE_B: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

/// Records the `traceparent` current during each call.
#[derive(Default)]
struct TracingSink(Mutex<Vec<Option<String>>>);

#[async_trait]
impl Sink for TracingSink {
    fn kind(&self) -> &'static str {
        "tracing"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.0.lock().unwrap().push(current_traceparent());
        vec![Ok(()); batch.len()]
    }
}

fn traced(lsn: u64, key: i64, trace: Option<&str>) -> Change {
    Change {
        trace: trace.map(|t| format!("00-{t}-b7ad6b7169203331-01")),
        ..change("s", lsn, key)
    }
}

#[tokio::test]
async fn deliver_continues_the_change_traces() {
    let capture = TraceCapture::new(1.0);
    let _guard = tracing::subscriber::set_default(capture.subscriber());
    let log = Arc::new(MemoryLog::new(1));
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let batch = vec![
        traced(0, 1, None),
        traced(1, 2, Some(TRACE_A)),
        traced(2, 3, Some(TRACE_B)),
        traced(3, 4, Some(TRACE_A)),
    ];
    log.append(&lease, 0, batch).await.unwrap();

    let sink = Arc::new(TracingSink::default());
    let worker = Worker::new(
        log.clone(),
        Arc::new(MemoryParking::new()),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        WorkerConfig::new(
            "p",
            ConsumerGroup("g".into()),
            ConsumerLease {
                member: "w".into(),
                epoch: 1,
            },
            vec![0],
        ),
    );
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    let deadline = Instant::now() + Duration::from_secs(3);
    while sink.0.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "timed out waiting for delivery");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    shutdown.cancel();
    handle.await.unwrap().unwrap();

    let calls = sink.0.lock().unwrap().clone();
    assert_eq!(calls.len(), 1, "{calls:?}");
    let seen = calls[0]
        .as_deref()
        .expect("delivered inside a sampled span");
    assert!(seen.starts_with(&format!("00-{TRACE_A}-")), "{seen}");

    let spans = capture.finished_spans();
    let deliver: Vec<_> = spans.iter().filter(|s| s.name == "walle.deliver").collect();
    assert_eq!(deliver.len(), 1, "{spans:?}");
    let span = deliver[0];
    assert_eq!(
        span.span_context.trace_id(),
        TraceId::from_hex(TRACE_A).unwrap()
    );
    assert_eq!(span.links.len(), 1);
    let attributes: Vec<String> = span
        .attributes
        .iter()
        .map(|kv| format!("{}={}", kv.key, kv.value))
        .collect();
    assert!(
        attributes.contains(&"pipeline=p".to_owned()),
        "{attributes:?}"
    );
    assert!(
        attributes.contains(&"changes=4".to_owned()),
        "{attributes:?}"
    );
}

/// Records the handback calls of a leased worker.
#[derive(Default)]
struct Handback(Mutex<Vec<String>>);

impl walle_core::cluster::LeaseHandback for Handback {
    fn release(&self, _name: &walle_core::cluster::LeaseName, epoch: u64) {
        self.0.lock().unwrap().push(format!("release {epoch}"));
    }

    fn relinquish(&self, _name: &walle_core::cluster::LeaseName, epoch: u64, reason: &str) {
        self.0
            .lock()
            .unwrap()
            .push(format!("relinquish {epoch} {reason}"));
    }
}

#[tokio::test]
async fn partition_handover_events_mark_start_and_stop() {
    use walle_core::cluster::{GuardClock, LeaseGuard, LeaseName, ManualClock};
    let capture = TraceCapture::new(1.0);
    let _guard = tracing::subscriber::set_default(capture.subscriber());
    let log = Arc::new(MemoryLog::new(1));
    let handback = Arc::new(Handback::default());
    let clock = Arc::new(ManualClock::new());
    let (control, guard) = LeaseGuard::issue(
        LeaseName::Partition {
            pipeline: "p".into(),
            partition: 0,
        },
        7,
        clock.now() + Duration::from_secs(3600),
        clock.clone(),
    );
    let (guards_tx, guards) = tokio::sync::watch::channel(std::collections::BTreeMap::new());
    let mut config = WorkerConfig::new(
        "p",
        ConsumerGroup("g".into()),
        ConsumerLease {
            member: "w".into(),
            epoch: 1,
        },
        Vec::new(),
    );
    config.assignment = walle_worker::Assignment::Leased {
        member: "w".into(),
        guards,
        handback: handback.clone(),
    };
    let worker = Worker::new(
        log,
        Arc::new(MemoryParking::new()),
        Arc::new(MemorySchemaRegistry::new()),
        Arc::new(TracingSink::default()),
        config,
    );
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    guards_tx.send_modify(|map| {
        map.insert("0".to_owned(), guard);
    });
    // Let the partition start, then revoke it.
    tokio::time::sleep(Duration::from_millis(200)).await;
    control.request_revoke();
    let deadline = Instant::now() + Duration::from_secs(3);
    while handback.0.lock().unwrap().is_empty() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the release"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    shutdown.cancel();
    handle.await.unwrap().unwrap();

    let spans = capture.finished_spans();
    let partition: Vec<_> = spans
        .iter()
        .filter(|s| s.name == "walle.partition")
        .collect();
    assert_eq!(partition.len(), 1, "{spans:?}");
    let events: Vec<Vec<String>> = partition[0]
        .events
        .iter()
        .filter(|e| e.name == "partition.handover")
        .map(|e| {
            e.attributes
                .iter()
                .map(|kv| format!("{}={}", kv.key, kv.value))
                .collect()
        })
        .collect();
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(
        events[0].contains(&"action=started".to_owned()),
        "{events:?}"
    );
    assert!(events[0].contains(&"epoch=7".to_owned()), "{events:?}");
    assert!(
        events[1].contains(&"action=stopped".to_owned()),
        "{events:?}"
    );
    assert!(
        events[1].contains(&"reason=revoked".to_owned()),
        "{events:?}"
    );
}
