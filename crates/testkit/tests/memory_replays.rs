use std::sync::Arc;

use walle_core::log::LogNamespaces;
use walle_core::{Change, SourceId};
use walle_testkit::replay_conformance::{self as c, ReplayFixture, SOURCE};
use walle_testkit::{MemoryLog, MemoryReplays};

async fn fixture(log: Arc<MemoryLog>) -> ReplayFixture {
    ReplayFixture {
        log: log.open(&SourceId::from(SOURCE)).await.unwrap(),
        store: Arc::new(MemoryReplays::new(Arc::clone(&log))),
        root: log,
    }
}

async fn make(partitions: u32) -> ReplayFixture {
    fixture(Arc::new(MemoryLog::new(partitions))).await
}

#[tokio::test]
async fn create_records_the_replay_and_holds_its_ranges() {
    c::create_records_the_replay_and_holds_its_ranges(make).await;
}

#[tokio::test]
async fn create_replay_on_trimmed_range_rolls_back() {
    c::create_replay_on_trimmed_range_rolls_back(make).await;
}

#[tokio::test]
async fn create_holds_every_range_or_none() {
    c::create_holds_every_range_or_none(make).await;
}

#[tokio::test]
async fn create_refuses_bad_ranges() {
    c::create_refuses_bad_ranges(make).await;
}

#[tokio::test]
async fn create_races_trim() {
    c::create_races_trim(make).await;
}

#[tokio::test]
async fn terminal_transition_stores_cursors_and_releases() {
    c::terminal_transition_stores_cursors_and_releases(make).await;
}

#[tokio::test]
async fn pending_replays_can_be_cancelled_or_failed() {
    c::pending_replays_can_be_cancelled_or_failed(make).await;
}

#[tokio::test]
async fn cancel_finished_replay_is_an_error() {
    c::cancel_finished_replay_is_an_error(make).await;
}

#[tokio::test]
async fn store_writes_are_epoch_fenced() {
    c::store_writes_are_epoch_fenced(make).await;
}

#[tokio::test]
async fn finish_needs_a_failure_exactly_when_failed() {
    c::finish_needs_a_failure_exactly_when_failed(make).await;
}

#[tokio::test]
async fn list_filters_by_pipeline_and_state() {
    c::list_filters_by_pipeline_and_state(make).await;
}

#[tokio::test]
async fn create_spans_the_shared_end() {
    c::create_spans_the_shared_end(
        async |partitions, entries: Vec<(u32, Change)>| {
            let log = Arc::new(MemoryLog::with_shared(partitions, entries));
            (fixture(Arc::clone(&log)).await, log)
        },
        async |log: &Arc<MemoryLog>, partition, to| {
            log.test_trim_shared_unchecked(partition, to).await
        },
    )
    .await;
}

#[tokio::test]
async fn run_all() {
    c::run_all(make).await;
}
