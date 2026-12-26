//! The janitor's WARN logs, captured with `walle_testkit::logs`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use walle::janitor::{self, JanitorSettings, Limits};
use walle_core::health::Readiness;
use walle_core::instances::{Instance, InstanceRegistry, InstanceReport, Totals};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::retention::{BacklogLimits, LogRetention, ReplayLimits};
use walle_telemetry::LogMetrics;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::{MemoryInstances, MemoryLog, MemoryReplays};

async fn commit(log: &MemoryLog, group: &str, at: u64) {
    let g = ConsumerGroup(group.into());
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    log.join(&g, &lease, 0).await.unwrap();
    log.commit(&g, &lease, 0, Offset(at)).await.unwrap();
}

/// A live instance whose config has `pipelines`.
fn instance(pipelines: &[&str]) -> Instance {
    Instance {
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
            pipelines: pipelines.iter().map(|p| (*p).to_owned()).collect(),
            blocked: None,
            log: None,
            cluster: None,
        },
    }
}

/// An orphaned group over the default `max_bytes` never blocks: its WARN names `walle log
/// forget-group` and says it does not block, once, not every tick. A configured pipeline over
/// the same limit blocks, and the block's start and end are logged.
#[tokio::test]
async fn orphan_and_block_warnings() {
    let lines = walle_testkit::logs::Capture::start();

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
    registry.heartbeat(&instance(&["live"])).await.unwrap();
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
            replays: Arc::new(MemoryReplays::new(log.clone())),
            replay_limits: ReplayLimits::default(),
            replay_leases: false,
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

    let logged = lines.text();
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

/// A janitor that finds the group already forgotten (by another one, say) still says which
/// replays it failed.
#[tokio::test]
async fn failed_replays_are_logged_when_the_group_was_forgotten_already() {
    use walle_core::replay::{ReplayRange, ReplaySpec, ReplayStore, Selection};
    let lines = walle_testkit::logs::Capture::start();
    let log = Arc::new(MemoryLog::new(1));
    log.join(
        &ConsumerGroup("live".into()),
        &ConsumerLease {
            member: "m".into(),
            epoch: 1,
        },
        0,
    )
    .await
    .unwrap();
    let store = Arc::new(MemoryReplays::new(log.clone()));
    let spec = ReplaySpec {
        pipeline: "gone".into(),
        target: None,
        selection: Selection::Offsets,
        ranges: vec![ReplayRange {
            partition: 0,
            from: Offset(0),
            to: Offset(0),
            cursor: None,
        }],
        tables: Vec::new(),
        keys: Vec::new(),
        rate: None,
        from_log_start: false,
    };
    let source = MemoryLog::DEFAULT_NAMESPACE.into();
    store.create(&source, spec, None).await.unwrap();
    // The orphan record of a group that has no rows any more.
    log.mark_orphans(&["gone".to_owned()].into(), &[].into())
        .await
        .unwrap();
    let registry = Arc::new(MemoryInstances::new());
    registry.heartbeat(&instance(&["live"])).await.unwrap();
    let shutdown = CancellationToken::new();
    let (task, mut report) = janitor::spawn(
        log.clone(),
        JanitorSettings {
            interval: Duration::from_millis(50),
            keep: Duration::ZERO,
            batch: 5000,
            vacuum_every: Duration::from_secs(1),
            orphan_grace: Some(Duration::ZERO),
            configured: ["live".to_owned()].into(),
            pipeline_sources: BTreeMap::new(),
            sources: Vec::new(),
            registry,
            replays: store,
            replay_limits: ReplayLimits::default(),
            replay_leases: false,
        },
        Arc::new(|_| BacklogLimits::default()),
        None,
        LogMetrics::new(&MetricsCapture::new().meter()),
        shutdown.clone(),
    );
    for _ in 0..3 {
        tokio::time::timeout(Duration::from_secs(10), report.changed())
            .await
            .expect("a tick")
            .unwrap();
    }
    shutdown.cancel();
    task.await.unwrap();
    let logged = lines.text();
    let failed: Vec<&str> = logged
        .lines()
        .filter(|l| l.contains("WARN") && l.contains("rp-1"))
        .collect();
    assert_eq!(failed.len(), 1, "{logged}");
    assert!(failed[0].contains("pipeline=gone"), "{logged}");
}
