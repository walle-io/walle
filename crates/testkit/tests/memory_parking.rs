use std::sync::Arc;

use walle_testkit::{MemoryLog, MemoryParking, parking_conformance as c};

/// A log and a parking store fenced by its consumer epochs.
async fn fenced() -> (Arc<MemoryLog>, MemoryParking) {
    let log = Arc::new(MemoryLog::new(2));
    let parking = MemoryParking::fenced_by(log.clone());
    (log, parking)
}

#[tokio::test]
async fn park_is_idempotent_on_offset() {
    c::park_is_idempotent_on_offset(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn blocked_keys_reflects_retrying_entries() {
    c::blocked_keys_reflects_retrying_entries(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn dead_blocks_under_deadblocks_only() {
    c::dead_blocks_under_deadblocks_only(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn due_returns_runs_in_head_order() {
    c::due_returns_runs_in_head_order(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn due_run_stops_at_dead_or_not_due() {
    c::due_run_stops_at_dead_or_not_due(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn due_run_len_caps_each_run() {
    c::due_run_len_caps_each_run(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn due_respects_next_attempt_at() {
    c::due_respects_next_attempt_at(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn failed_updates_attempts_and_schedule() {
    c::failed_updates_attempts_and_schedule(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn usage_counts_messages_and_bytes() {
    c::usage_counts_messages_and_bytes(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn purge_oldest_tombstones_and_fits_limits() {
    c::purge_oldest_tombstones_and_fits_limits(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn expire_dead_only_touches_old_dead() {
    c::expire_dead_only_touches_old_dead(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn expire_dead_counts_from_death_not_park() {
    c::expire_dead_counts_from_death_not_park(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn retry_now_revives_dead() {
    c::retry_now_revives_dead(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn remove_tombstones_with_reason() {
    c::remove_tombstones_with_reason(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn remove_where_tombstones_by_status() {
    c::remove_where_tombstones_by_status(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn tombstone_is_listed() {
    c::tombstone_is_listed(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn pipelines_are_isolated() {
    c::pipelines_are_isolated(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn partitions_are_isolated() {
    c::partitions_are_isolated(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn due_limit_applies_after_head_selection() {
    c::due_limit_applies_after_head_selection(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn due_respects_total_budget() {
    c::due_respects_total_budget(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn failed_to_dead_keeps_key_blocked_under_deadblocks() {
    c::failed_to_dead_keeps_key_blocked_under_deadblocks(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn retry_now_on_non_head_does_not_make_it_due() {
    c::retry_now_on_non_head_does_not_make_it_due(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn any_parked_reflects_entries() {
    c::any_parked_reflects_entries(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn run_all() {
    c::run_all(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn get_returns_entry_of_pipeline_only() {
    c::get_returns_entry_of_pipeline_only(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn list_after_cursor() {
    c::list_after_cursor(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn error_kind_and_status_round_trip() {
    c::error_kind_and_status_round_trip(async || MemoryParking::new()).await;
}

#[tokio::test]
async fn fenced_park_is_rejected_and_writes_nothing() {
    c::fenced_park_is_rejected_and_writes_nothing(fenced).await;
}

#[tokio::test]
async fn fenced_writes_are_rejected_and_change_nothing() {
    c::fenced_writes_are_rejected_and_change_nothing(fenced).await;
}

#[tokio::test]
async fn fenced_redelivery_begin_is_rejected() {
    c::fenced_redelivery_begin_is_rejected(fenced).await;
}

#[tokio::test]
async fn unfenced_operator_calls_still_work() {
    c::unfenced_operator_calls_still_work(fenced).await;
}

#[tokio::test]
async fn stale_park_after_takeover_is_fenced() {
    c::stale_park_after_takeover_is_fenced(fenced).await;
}

#[tokio::test]
async fn run_fenced() {
    c::run_fenced(fenced).await;
}
