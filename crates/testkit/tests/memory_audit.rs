use walle_testkit::{MemoryAudit, audit_conformance as c};

#[tokio::test]
async fn begin_then_finish_ok() {
    c::begin_then_finish_ok(async || MemoryAudit::new()).await;
}

#[tokio::test]
async fn finish_unknown_id_errors() {
    c::finish_unknown_id_errors(async || MemoryAudit::new()).await;
}

#[tokio::test]
async fn record_denied_is_one_row() {
    c::record_denied_is_one_row(async || MemoryAudit::new()).await;
}

#[tokio::test]
async fn list_newest_first_with_cursor() {
    c::list_newest_first_with_cursor(async || MemoryAudit::new()).await;
}

#[tokio::test]
async fn list_filters_actor_and_action() {
    c::list_filters_actor_and_action(async || MemoryAudit::new()).await;
}

#[tokio::test]
async fn prune_deletes_only_older() {
    c::prune_deletes_only_older(async || MemoryAudit::new()).await;
}

#[tokio::test]
async fn params_round_trip_json() {
    c::params_round_trip_json(async || MemoryAudit::new()).await;
}

#[tokio::test]
async fn run_all() {
    c::run_all(async || MemoryAudit::new()).await;
}
