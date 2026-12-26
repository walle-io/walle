use walle_testkit::{MemoryBackfills, backfill_conformance as c};

#[tokio::test]
async fn create_assigns_increasing_ids_and_pending() {
    c::create_assigns_increasing_ids_and_pending(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn create_initial_is_idempotent_per_key() {
    c::create_initial_is_idempotent_per_key(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn transitions_follow_the_state_machine() {
    c::transitions_follow_the_state_machine(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn chunk_done_accumulates_and_last_completes() {
    c::chunk_done_accumulates_and_last_completes(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn list_filters_by_source_and_state() {
    c::list_filters_by_source_and_state(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn cancel_wins_over_a_later_chunk_done() {
    c::cancel_wins_over_a_later_chunk_done(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn note_error_records_until_the_next_chunk() {
    c::note_error_records_until_the_next_chunk(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn start_records_the_plan_once() {
    c::start_records_the_plan_once(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn chunk_done_per_range_completes_only_when_all_ranges_are_settled() {
    c::chunk_done_per_range_completes_only_when_all_ranges_are_settled(async || {
        MemoryBackfills::new()
    })
    .await;
}

#[tokio::test]
async fn requeue_keeps_the_higher_attempts_and_cap_gives_up() {
    c::requeue_keeps_the_higher_attempts_and_cap_gives_up(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn followups_survive_a_reload() {
    c::followups_survive_a_reload(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn gave_up_keys_are_kept_bounded_and_counted() {
    c::gave_up_keys_are_kept_bounded_and_counted(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn chunk_done_on_a_terminal_backfill_is_invalid_transition() {
    c::chunk_done_on_a_terminal_backfill_is_invalid_transition(async || MemoryBackfills::new())
        .await;
}

#[tokio::test]
async fn run_all() {
    c::run_all(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn fenced_fail_is_refused_once_a_newer_epoch_is_recorded() {
    c::fenced_fail_is_refused_once_a_newer_epoch_is_recorded(
        async || MemoryBackfills::new(),
        async |store: &MemoryBackfills, writer: &str, epoch: u64| {
            store.record_epoch(writer, epoch).await;
        },
    )
    .await;
}

#[tokio::test]
async fn record_key_fills_only_unset_key_columns() {
    c::record_key_fills_only_unset_key_columns(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn record_throttle_upserts_per_source_only_on_change() {
    c::record_throttle_upserts_per_source_only_on_change(async || MemoryBackfills::new()).await;
}

#[tokio::test]
async fn stale_progress_is_refused_after_a_takeover() {
    c::stale_progress_is_refused_after_a_takeover(
        async || MemoryBackfills::new(),
        async |store: &MemoryBackfills, writer: &str, epoch: u64| {
            store.record_epoch(writer, epoch).await;
        },
    )
    .await;
}

#[tokio::test]
async fn stale_writes_are_refused_after_a_takeover() {
    c::stale_writes_are_refused_after_a_takeover(
        async || MemoryBackfills::new(),
        async |store: &MemoryBackfills, writer: &str, epoch: u64| {
            store.record_epoch(writer, epoch).await;
        },
    )
    .await;
}
