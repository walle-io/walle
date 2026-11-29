use walle_testkit::{MemoryInstances, instances_conformance as c};

#[tokio::test]
async fn heartbeat_upserts() {
    c::heartbeat_upserts(async || MemoryInstances::new()).await;
}

#[tokio::test]
async fn list_returns_report_round_trip() {
    c::list_returns_report_round_trip(async || MemoryInstances::new()).await;
}

#[tokio::test]
async fn remove_deletes() {
    c::remove_deletes(async || MemoryInstances::new()).await;
}

#[tokio::test]
async fn prune_only_stale() {
    c::prune_only_stale(async || MemoryInstances::new()).await;
}

#[tokio::test]
async fn list_reports_registry_clock() {
    c::list_reports_registry_clock(async || MemoryInstances::new()).await;
}
