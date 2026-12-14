//! Behaviour every `InstanceRegistry` must have. Call `run_all` from a backend's tests.
//!
//! Each check takes `make`, which must return an empty, fully isolated registry (for a database
//! backend: a fresh database), because checks assert on counts.

use std::collections::BTreeMap;
use std::time::Duration;

use uuid::Uuid;
use walle_core::cluster::ClusterMode;
use walle_core::emit::{BlockMap, Blocked};
use walle_core::health::{ComponentStatus, ReadinessReport};
use walle_core::instances::{
    ClusterReport, Instance, InstanceRegistry, InstanceReport, LogSummary, PipelineTotals,
    SlotReport, Totals,
};
use walle_core::retention::LimitKind;

/// An instance with every field set; `last_seen` is deliberately wrong (the registry stamps it).
pub fn instance(id: u128) -> Instance {
    Instance {
        id: Uuid::from_u128(id),
        hostname: format!("host-{id}"),
        version: "0.0.1".into(),
        roles: vec!["reader".into(), "worker".into()],
        started_at: 1_700_000_000_000_000 + i64::try_from(id).unwrap_or(0),
        last_seen: 0,
        config_digest: format!("{id:064x}"),
        report: InstanceReport {
            readiness: ReadinessReport {
                ready: false,
                starting: false,
                shutting_down: false,
                components: vec![
                    ComponentStatus {
                        name: "reader:main".into(),
                        ready: true,
                        role_state: None,
                        degraded: Vec::new(),
                    },
                    ComponentStatus {
                        name: "worker:orders".into(),
                        ready: false,
                        role_state: None,
                        degraded: Vec::new(),
                    },
                ],
                blocked: BlockMap::from([(
                    "main".into(),
                    Blocked {
                        pipelines: vec!["orders".into()],
                        reasons: vec![LimitKind::Bytes],
                    },
                )]),
            },
            totals: Totals {
                sources: BTreeMap::from([("main".into(), 9_007_199_254_740_993)]),
                appended: 12,
                pipelines: BTreeMap::from([(
                    "orders".into(),
                    PipelineTotals {
                        delivered: 10,
                        failed: 1,
                        filtered: 2,
                        parked: 1,
                    },
                )]),
            },
            slots: vec![SlotReport {
                source: "main".into(),
                slot: "walle_apply_main".into(),
                lag_bytes: Some(4096),
                wal_status: Some("reserved".into()),
                active: true,
            }],
            paused: BTreeMap::from([("orders".into(), false)]),
            pipelines: vec!["orders".into()],
            blocked: Some(Blocked {
                pipelines: vec!["orders".into()],
                reasons: vec![LimitKind::Bytes, LimitKind::Age],
            }),
            log: Some(LogSummary {
                bytes: 1 << 40,
                entries: 12,
                oldest_age_secs: Some(90),
            }),
            cluster: Some(ClusterReport {
                mode: ClusterMode::Distributed,
                leads: vec!["main".into()],
                partitions: BTreeMap::from([("orders".into(), vec![0, 2])]),
                halted_sources: BTreeMap::new(),
                halted_partitions: BTreeMap::from([(
                    "orders".into(),
                    BTreeMap::from([(2, "sink diverged".into())]),
                )]),
            }),
        },
    }
}

/// `stored` is `sent` with the registry's `last_seen`.
fn assert_stored(stored: &Instance, sent: &Instance) {
    assert!(stored.last_seen > 0, "{stored:?}");
    let mut expected = sent.clone();
    expected.last_seen = stored.last_seen;
    assert_eq!(stored, &expected);
}

/// The listed instances, checking that the registry's clock is never behind a `last_seen`.
async fn list_all<R: InstanceRegistry>(registry: &R) -> Vec<Instance> {
    let listing = registry.list().await.unwrap();
    assert!(listing.now > 0, "{listing:?}");
    for i in &listing.instances {
        assert!(listing.now >= i.last_seen, "{listing:?}");
    }
    listing.instances
}

/// `list` reports the clock that stamps `last_seen`, so a reader on another host judges
/// staleness without its own clock.
pub async fn list_reports_registry_clock<R: InstanceRegistry>(make: impl AsyncFn() -> R) {
    let registry = make().await;
    let empty = registry.list().await.unwrap();
    assert!(empty.instances.is_empty() && empty.now > 0, "{empty:?}");
    registry.heartbeat(&instance(1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let later = registry.list().await.unwrap();
    let age = later.now - later.instances[0].last_seen;
    assert!(
        age >= 150_000,
        "200 ms after the heartbeat, its age is {age} us"
    );
    assert!(later.now >= empty.now, "{later:?}");
}

pub async fn heartbeat_upserts<R: InstanceRegistry>(make: impl AsyncFn() -> R) {
    let registry = make().await;
    let mut sent = instance(1);
    registry.heartbeat(&sent).await.unwrap();
    let first = list_all(&registry).await;
    assert_eq!(first.len(), 1, "{first:?}");
    assert_stored(&first[0], &sent);

    sent.report.readiness.ready = true;
    sent.report.totals.appended = 20;
    sent.roles = vec!["api".into()];
    sent.config_digest = "changed".into();
    registry.heartbeat(&sent).await.unwrap();
    let second = list_all(&registry).await;
    assert_eq!(second.len(), 1, "one row per id: {second:?}");
    assert_stored(&second[0], &sent);
    assert!(second[0].last_seen >= first[0].last_seen, "{second:?}");
}

pub async fn list_returns_report_round_trip<R: InstanceRegistry>(make: impl AsyncFn() -> R) {
    let registry = make().await;
    assert!(list_all(&registry).await.is_empty());
    let (a, b) = (instance(2), instance(1));
    let mut empty = instance(3);
    empty.roles = Vec::new();
    empty.report.slots = Vec::new();
    empty.report.totals = Totals::default();
    empty.report.paused = BTreeMap::new();
    empty.report.slots.push(SlotReport {
        source: "other".into(),
        slot: "walle_apply_other".into(),
        lag_bytes: None,
        wal_status: None,
        active: false,
    });
    for sent in [&a, &b, &empty] {
        registry.heartbeat(sent).await.unwrap();
    }
    let listed = list_all(&registry).await;
    assert_eq!(listed.len(), 3, "{listed:?}");
    // Ordered by id.
    assert_stored(&listed[0], &b);
    assert_stored(&listed[1], &a);
    assert_stored(&listed[2], &empty);
}

pub async fn remove_deletes<R: InstanceRegistry>(make: impl AsyncFn() -> R) {
    let registry = make().await;
    let (a, b) = (instance(1), instance(2));
    registry.heartbeat(&a).await.unwrap();
    registry.heartbeat(&b).await.unwrap();
    registry.remove(a.id).await.unwrap();
    let listed = list_all(&registry).await;
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0].id, b.id);
    // Removing an unknown or already removed id is not an error.
    registry.remove(a.id).await.unwrap();
    registry.remove(Uuid::from_u128(99)).await.unwrap();
    registry.remove(b.id).await.unwrap();
    assert!(list_all(&registry).await.is_empty());
}

pub async fn prune_only_stale<R: InstanceRegistry>(make: impl AsyncFn() -> R) {
    let registry = make().await;
    let (stale, fresh) = (instance(1), instance(2));
    registry.heartbeat(&stale).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    registry.heartbeat(&fresh).await.unwrap();

    assert_eq!(registry.prune(Duration::from_secs(3600)).await.unwrap(), 0);
    assert_eq!(list_all(&registry).await.len(), 2);
    assert_eq!(registry.prune(Duration::from_millis(500)).await.unwrap(), 1);
    let listed = list_all(&registry).await;
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0].id, fresh.id);
    // A heartbeat makes an instance fresh again.
    registry.heartbeat(&stale).await.unwrap();
    assert_eq!(registry.prune(Duration::from_millis(500)).await.unwrap(), 0);
    assert_eq!(list_all(&registry).await.len(), 2);
}

pub async fn run_all<R: InstanceRegistry>(make: impl AsyncFn() -> R) {
    heartbeat_upserts(&make).await;
    list_returns_report_round_trip(&make).await;
    remove_deletes(&make).await;
    prune_only_stale(&make).await;
    list_reports_registry_clock(&make).await;
}
