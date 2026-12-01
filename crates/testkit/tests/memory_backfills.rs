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
