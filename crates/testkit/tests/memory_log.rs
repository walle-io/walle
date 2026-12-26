use std::sync::Arc;

use walle_core::SourceId;
use walle_core::log::{LogNamespaces, LogStore, Offset};
use walle_testkit::{MemoryLog, log_conformance as c, resolve_conformance};

fn src(id: &str) -> SourceId {
    SourceId::from(id)
}

/// A fresh log's view of namespace `a`.
async fn view(n: u32) -> Arc<dyn LogStore> {
    MemoryLog::new(n).open(&src("a")).await.unwrap()
}

/// A fresh log as its own retention root and view (its default namespace, which its
/// `LogRetention` trims).
async fn rooted(n: u32) -> (Arc<MemoryLog>, Arc<dyn LogStore>) {
    let log = Arc::new(MemoryLog::new(n));
    (log.clone(), log)
}

#[tokio::test]
async fn append_assigns_contiguous_offsets() {
    c::append_assigns_contiguous_offsets(view).await;
}

#[tokio::test]
async fn empty_append_consumes_nothing() {
    c::empty_append_consumes_nothing(view).await;
}

#[tokio::test]
async fn empty_append_fences_lower_epochs() {
    c::empty_append_fences_lower_epochs(view).await;
}

#[tokio::test]
async fn read_returns_in_order_and_respects_max() {
    c::read_returns_in_order_and_respects_max(view).await;
}

#[tokio::test]
async fn read_past_end_errors() {
    c::read_past_end_errors(view).await;
}

#[tokio::test]
async fn partitions_are_independent() {
    c::partitions_are_independent(view).await;
}

#[tokio::test]
async fn bad_partition_errors() {
    c::bad_partition_errors(view).await;
}

#[tokio::test]
async fn stale_epoch_is_fenced() {
    c::stale_epoch_is_fenced(view).await;
}

#[tokio::test]
async fn fencing_spans_partitions() {
    c::fencing_spans_partitions(view).await;
}

#[tokio::test]
async fn writers_fence_independently() {
    c::writers_fence_independently(view).await;
}

#[tokio::test]
async fn commit_roundtrip() {
    c::commit_roundtrip(view).await;
}

#[tokio::test]
async fn end_tracks_appends() {
    c::end_tracks_appends(view).await;
}

#[tokio::test]
async fn wait_for_returns_true_when_data_exists() {
    c::wait_for_returns_true_when_data_exists(view).await;
}

#[tokio::test]
async fn wait_for_wakes_on_append() {
    c::wait_for_wakes_on_append(view).await;
}

#[tokio::test]
async fn wait_for_times_out() {
    c::wait_for_times_out(view).await;
}

#[tokio::test]
async fn stale_consumer_is_fenced() {
    c::stale_consumer_is_fenced(view).await;
}

#[tokio::test]
async fn commit_cannot_regress() {
    c::commit_cannot_regress(view).await;
}

#[tokio::test]
async fn commit_past_end_errors() {
    c::commit_past_end_errors(view).await;
}

#[tokio::test]
async fn read_empty_partition_from_zero_is_empty() {
    c::read_empty_partition_from_zero_is_empty(view).await;
}

#[tokio::test]
async fn read_max_zero_is_empty() {
    c::read_max_zero_is_empty(view).await;
}

#[tokio::test]
async fn reappending_same_batch_appends_nothing() {
    c::reappending_same_batch_appends_nothing(view).await;
}

#[tokio::test]
async fn partial_replay_appends_only_new() {
    c::partial_replay_appends_only_new(view).await;
}

#[tokio::test]
async fn same_position_distinct_keys_are_kept() {
    c::same_position_distinct_keys_are_kept(view).await;
}

#[tokio::test]
async fn dedupe_is_per_writer() {
    c::dedupe_is_per_writer(view).await;
}

#[tokio::test]
async fn dedupe_is_per_partition() {
    c::dedupe_is_per_partition(view).await;
}

#[tokio::test]
async fn join_returns_existing_commit() {
    c::join_returns_existing_commit(view).await;
}

#[tokio::test]
async fn join_fresh_group_on_untrimmed_log_starts_at_zero() {
    c::join_fresh_group_on_untrimmed_log_starts_at_zero(view).await;
}

#[tokio::test]
async fn join_is_fenced_like_commit() {
    c::join_is_fenced_like_commit(view).await;
}

#[tokio::test]
async fn claim_records_epoch_for_committed_group() {
    c::claim_records_epoch_for_committed_group(view).await;
}

#[tokio::test]
async fn claim_with_lower_epoch_is_fenced_and_records_nothing() {
    c::claim_with_lower_epoch_is_fenced_and_records_nothing(view).await;
}

#[tokio::test]
async fn claim_fresh_group_starts_at_log_start() {
    c::claim_fresh_group_starts_at_log_start(rooted).await;
}

#[tokio::test]
async fn floor_is_none_until_raised() {
    c::floor_is_none_until_raised(view).await;
}

#[tokio::test]
async fn join_fresh_group_starts_at_log_start() {
    c::join_fresh_group_starts_at_log_start(rooted).await;
}

#[tokio::test]
async fn read_below_start_is_truncated() {
    c::read_below_start_is_truncated(rooted).await;
}

#[tokio::test]
async fn read_of_fully_trimmed_partition_is_truncated() {
    c::read_of_fully_trimmed_partition_is_truncated(rooted).await;
}

#[tokio::test]
async fn run_trimmed() {
    c::run_trimmed(rooted).await;
}

#[tokio::test]
async fn join_at_holds_from() {
    c::join_at_holds_from(rooted).await;
}

#[tokio::test]
async fn join_at_below_start_is_truncated_and_writes_nothing() {
    c::join_at_below_start_is_truncated_and_writes_nothing(rooted).await;
}

#[tokio::test]
async fn join_at_returns_an_existing_commit() {
    c::join_at_returns_an_existing_commit(rooted).await;
}

#[tokio::test]
async fn join_at_races_trim() {
    c::join_at_races_trim(rooted).await;
}

#[tokio::test]
async fn claim_existing_without_a_row_writes_nothing() {
    c::claim_existing_without_a_row_writes_nothing(view).await;
}

#[tokio::test]
async fn commit_existing_without_a_row_writes_nothing() {
    c::commit_existing_without_a_row_writes_nothing(rooted).await;
}

#[tokio::test]
async fn commit_existing_is_a_commit_on_a_row() {
    c::commit_existing_is_a_commit_on_a_row(view).await;
}

#[tokio::test]
async fn first_offset_at_finds_batch_by_append_time() {
    c::first_offset_at_finds_batch_by_append_time(
        rooted,
        async |log: &MemoryLog, physical, start, at| {
            log.test_set_append_time(physical, start, at).await
        },
    )
    .await;
}

async fn set_time(log: &MemoryLog, physical: u32, start: Offset, at: i64) {
    log.test_set_append_time(physical, start, at).await
}

#[tokio::test]
async fn oldest_is_the_log_start_and_its_append_time() {
    c::oldest_is_the_log_start_and_its_append_time(rooted, set_time).await;
}

/// `walle_core::replay::resolve` over this log.
macro_rules! resolve {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            resolve_conformance::$check(rooted, set_time).await;
        }
    )+};
}

resolve!(
    resolve_time_range_per_partition,
    resolve_time_range_edges_follow_offset_order,
    resolve_offsets_defaults_to_end,
    resolve_rejects_unknown_partition_and_reversed_range,
    resolve_empty_selection_names_oldest_entry,
    resolve_time_refuses_trimmed_partitions,
    resolve_time_sees_a_trim_between_its_reads,
    resolve_time_accepts_a_quiet_partition,
    resolve_time_keeps_the_newest_trimmed_time,
    resolve_time_allows_a_trim_before_the_range,
    from_log_start_clamps,
);

#[tokio::test]
async fn resolve_time_falls_back_without_a_record() {
    resolve_conformance::resolve_time_falls_back_without_a_record(
        rooted,
        set_time,
        async |log: &MemoryLog, physical, to| log.test_trim_unrecorded(physical, to).await,
    )
    .await;
}

#[tokio::test]
async fn the_unrecorded_time_never_moves_back() {
    resolve_conformance::the_unrecorded_time_never_moves_back(
        rooted,
        set_time,
        async |log: &MemoryLog, physical, to| log.test_trim_unrecorded(physical, to).await,
    )
    .await;
}

#[test]
#[should_panic(expected = "at least one partition")]
fn memory_log_rejects_zero_partitions() {
    let _ = MemoryLog::new(0);
}

#[tokio::test]
async fn run_all() {
    c::run_all(view).await;
}
