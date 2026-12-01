use walle_testkit::{MemoryLog, log_conformance as c};

#[tokio::test]
async fn append_assigns_contiguous_offsets() {
    c::append_assigns_contiguous_offsets(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn empty_append_consumes_nothing() {
    c::empty_append_consumes_nothing(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn empty_append_fences_lower_epochs() {
    c::empty_append_fences_lower_epochs(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn read_returns_in_order_and_respects_max() {
    c::read_returns_in_order_and_respects_max(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn read_past_end_errors() {
    c::read_past_end_errors(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn partitions_are_independent() {
    c::partitions_are_independent(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn bad_partition_errors() {
    c::bad_partition_errors(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn stale_epoch_is_fenced() {
    c::stale_epoch_is_fenced(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn fencing_spans_partitions() {
    c::fencing_spans_partitions(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn writers_fence_independently() {
    c::writers_fence_independently(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn commit_roundtrip() {
    c::commit_roundtrip(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn end_tracks_appends() {
    c::end_tracks_appends(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn wait_for_returns_true_when_data_exists() {
    c::wait_for_returns_true_when_data_exists(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn wait_for_wakes_on_append() {
    c::wait_for_wakes_on_append(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn wait_for_times_out() {
    c::wait_for_times_out(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn stale_consumer_is_fenced() {
    c::stale_consumer_is_fenced(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn commit_cannot_regress() {
    c::commit_cannot_regress(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn commit_past_end_errors() {
    c::commit_past_end_errors(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn read_empty_partition_from_zero_is_empty() {
    c::read_empty_partition_from_zero_is_empty(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn read_max_zero_is_empty() {
    c::read_max_zero_is_empty(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn reappending_same_batch_appends_nothing() {
    c::reappending_same_batch_appends_nothing(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn partial_replay_appends_only_new() {
    c::partial_replay_appends_only_new(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn same_position_distinct_keys_are_kept() {
    c::same_position_distinct_keys_are_kept(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn dedupe_is_per_writer() {
    c::dedupe_is_per_writer(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn dedupe_is_per_partition() {
    c::dedupe_is_per_partition(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn join_returns_existing_commit() {
    c::join_returns_existing_commit(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn join_fresh_group_on_untrimmed_log_starts_at_zero() {
    c::join_fresh_group_on_untrimmed_log_starts_at_zero(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn join_is_fenced_like_commit() {
    c::join_is_fenced_like_commit(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn claim_records_epoch_for_committed_group() {
    c::claim_records_epoch_for_committed_group(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn claim_with_lower_epoch_is_fenced_and_records_nothing() {
    c::claim_with_lower_epoch_is_fenced_and_records_nothing(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn claim_fresh_group_starts_at_log_start() {
    c::claim_fresh_group_starts_at_log_start(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn floor_is_none_until_raised() {
    c::floor_is_none_until_raised(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn join_fresh_group_starts_at_log_start() {
    c::join_fresh_group_starts_at_log_start(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn read_below_start_is_truncated() {
    c::read_below_start_is_truncated(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn read_of_fully_trimmed_partition_is_truncated() {
    c::read_of_fully_trimmed_partition_is_truncated(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn run_trimmed() {
    c::run_trimmed(async |n| MemoryLog::new(n)).await;
}

#[test]
#[should_panic(expected = "at least one partition")]
fn memory_log_rejects_zero_partitions() {
    let _ = MemoryLog::new(0);
}

#[tokio::test]
async fn run_all() {
    c::run_all(async |n| MemoryLog::new(n)).await;
}
