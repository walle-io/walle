use walle_core::Change;
use walle_core::log::Offset;
use walle_testkit::{MemoryLog, namespace_conformance as c};

async fn seed(partitions: u32, entries: Vec<(u32, Change)>) -> MemoryLog {
    MemoryLog::with_shared(partitions, entries)
}

async fn trim_shared(log: &MemoryLog, partition: u32, to: Offset) {
    log.test_trim_shared_unchecked(partition, to).await;
}

#[tokio::test]
async fn views_are_isolated() {
    c::views_are_isolated(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn open_is_idempotent_and_listed() {
    c::open_is_idempotent_and_listed(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn namespace_mismatch_is_refused() {
    c::namespace_mismatch_is_refused(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn commit_refuses_a_foreign_namespace() {
    c::commit_refuses_a_foreign_namespace(async |n| MemoryLog::new(n)).await;
}

async fn unadopt(log: &MemoryLog, group: &str, partition: u32) {
    log.test_unadopt(group, partition).await;
}

#[tokio::test]
async fn commit_adopts_an_unadopted_row() {
    c::commit_adopts_an_unadopted_row(async |n| MemoryLog::new(n), unadopt).await;
}

#[tokio::test]
async fn join_skips_a_trimmed_gap_above_the_shared_end() {
    c::join_skips_a_trimmed_gap_above_the_shared_end(seed).await;
}

#[tokio::test]
async fn views_do_not_wake_each_other() {
    c::views_do_not_wake_each_other(async |n| MemoryLog::new(n)).await;
}

#[tokio::test]
async fn stream_continues_after_the_shared_end() {
    c::stream_continues_after_the_shared_end(seed).await;
}

#[tokio::test]
async fn read_never_mixes_segments() {
    c::read_never_mixes_segments(seed).await;
}

#[tokio::test]
async fn join_starts_at_the_stream_start() {
    c::join_starts_at_the_stream_start(seed, trim_shared).await;
}

#[tokio::test]
async fn replay_dedupe_spans_the_shared_end() {
    c::replay_dedupe_spans_the_shared_end(seed).await;
}

#[tokio::test]
async fn join_at_spans_the_shared_end() {
    c::join_at_spans_the_shared_end(seed, trim_shared).await;
}

#[tokio::test]
async fn first_offset_at_spans_the_shared_end() {
    c::first_offset_at_spans_the_shared_end(seed, async |log: &MemoryLog, physical, start, at| {
        log.test_set_append_time(physical, start, at).await
    })
    .await;
}

#[tokio::test]
async fn oldest_spans_the_shared_end() {
    c::oldest_spans_the_shared_end(
        seed,
        trim_shared,
        async |log: &MemoryLog, physical, start, at| {
            log.test_set_append_time(physical, start, at).await
        },
    )
    .await;
}

#[tokio::test]
async fn deleted_spans_the_shared_end() {
    c::deleted_spans_the_shared_end(
        seed,
        trim_shared,
        async |log: &MemoryLog, physical, start, at| {
            log.test_set_append_time(physical, start, at).await
        },
    )
    .await;
}

#[tokio::test]
async fn join_at_and_claim_existing_adopt_an_unadopted_row() {
    c::join_at_and_claim_existing_adopt_an_unadopted_row(async |n| MemoryLog::new(n), unadopt)
        .await;
}

#[tokio::test]
async fn run_all() {
    c::run_all(async |n| MemoryLog::new(n)).await;
    c::run_shared(seed, trim_shared).await;
    c::run_unadopted(async |n| MemoryLog::new(n), unadopt).await;
}
