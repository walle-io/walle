//! The janitor's WARN logs, captured with a scoped subscriber. Its own test binary with one
//! test: tracing's per-callsite interest is global, so a capture races other tests that hit the
//! same callsites on other threads.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use walle::janitor::{self, JanitorSettings, Limits};
use walle_core::health::Readiness;
use walle_core::instances::{Instance, InstanceRegistry, InstanceReport, Totals};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::retention::BacklogLimits;
use walle_telemetry::LogMetrics;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::{MemoryInstances, MemoryLog};

/// Collects formatted log lines.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Lines {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn commit(log: &MemoryLog, group: &str, at: u64) {
    let g = ConsumerGroup(group.into());
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    log.join(&g, &lease, 0).await.unwrap();
    log.commit(&g, &lease, 0, Offset(at)).await.unwrap();
}

/// An orphaned group over the default `max_bytes` never blocks: its WARN names `walle log
/// forget-group` and says it does not block, once, not every tick. A configured pipeline over
/// the same limit blocks, and the block's start and end are logged.
#[tokio::test]
async fn orphan_and_block_warnings() {
    let lines = Lines::default();
    let writer = lines.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let log = Arc::new(MemoryLog::new(1));
    let writer = WriterLease {
        writer: "reader:main".into(),
        epoch: 1,
    };
    for lsn in [10, 20] {
        let changes = (0..10)
            .map(|i| walle_testkit::change("main", lsn * 100 + i, i as i64))
            .collect();
        log.append(&writer, 0, changes).await.unwrap();
    }
    commit(&log, "live", 0).await;
    commit(&log, "gone", 0).await;

    let registry = Arc::new(MemoryInstances::new());
    registry
        .heartbeat(&Instance {
            id: Uuid::from_u128(1),
            hostname: "h".into(),
            version: "0".into(),
            roles: vec!["worker".into()],
            started_at: 0,
            last_seen: 0,
            config_digest: String::new(),
            report: InstanceReport {
                readiness: Readiness::new().report(),
                totals: Totals::default(),
                slots: Vec::new(),
                paused: BTreeMap::new(),
                pipelines: vec!["live".into()],
                blocked: None,
                log: None,
                cluster: None,
            },
        })
        .await
        .unwrap();
    let limits: Limits = Arc::new(|_| BacklogLimits {
        max_bytes: Some(1),
        ..BacklogLimits::default()
    });
    let capture = MetricsCapture::new();
    let shutdown = CancellationToken::new();
    let (block_tx, _blocked) = walle_core::emit::AppendGate::channel();
    let (task, mut report) = janitor::spawn(
        log.clone(),
        JanitorSettings {
            interval: Duration::from_millis(50),
            keep: Duration::ZERO,
            batch: 5000,
            vacuum_every: Duration::from_secs(1),
            orphan_grace: Some(Duration::from_secs(3600)),
            configured: ["live".to_owned()].into(),
            pipeline_sources: [("live".to_owned(), walle_core::SourceId::from("main"))].into(),
            sources: vec!["main".into()],
            registry,
        },
        limits,
        Some(block_tx),
        LogMetrics::new(&capture.meter()),
        shutdown.clone(),
    );
    let wait = Duration::from_secs(10);
    let blocked = tokio::time::timeout(
        wait,
        report.wait_for(|r| r.blocked.is_some() && !r.orphans.is_empty()),
    )
    .await
    .expect("blocked")
    .unwrap()
    .blocked
    .clone()
    .unwrap();
    assert_eq!(blocked.pipelines, ["live"], "the orphan does not block");
    for _ in 0..5 {
        tokio::time::timeout(wait, report.changed())
            .await
            .expect("a tick")
            .unwrap();
    }
    // The configured pipeline catches up: the block ends, though the orphan is still behind.
    commit(&log, "live", 20).await;
    tokio::time::timeout(wait, report.wait_for(|r| r.blocked.is_none()))
        .await
        .expect("unblocked")
        .unwrap();
    shutdown.cancel();
    task.await.unwrap();

    let logged = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
    let orphan: Vec<&str> = logged
        .lines()
        .filter(|l| l.contains("consumer group is orphaned"))
        .collect();
    assert_eq!(orphan.len(), 1, "warned once, not every tick: {logged}");
    assert!(orphan[0].contains("WARN"), "{logged}");
    assert!(
        orphan[0].contains("walle log forget-group gone"),
        "{logged}"
    );
    assert!(
        orphan[0].contains("forgotten_in=\"1h\"") || orphan[0].contains("forgotten_in=\"59m"),
        "{logged}"
    );
    assert!(
        orphan[0].contains("max_bytes 1 B")
            && orphan[0].contains("never blocks a reader: the log grows until it is forgotten"),
        "{logged}"
    );
    let block: Vec<&str> = logged
        .lines()
        .filter(|l| l.contains("reached a discard: block limit"))
        .collect();
    assert_eq!(block.len(), 1, "{logged}");
    assert!(block[0].contains("pipeline=live"), "{logged}");
    assert!(block[0].contains("max_bytes 1 B"), "{logged}");
    // It names the one source it holds (decision N7).
    assert!(block[0].contains("source=main"), "{logged}");
    assert!(block[0].contains("source main's reader waits"), "{logged}");
    assert!(
        logged.contains("is under its discard: block limits again: source main's reader resumes"),
        "{logged}"
    );
}
