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
async fn run_all() {
    c::run_all(async |n| MemoryLog::new(n)).await;
}
