use std::sync::Arc;

use walle_core::Change;
use walle_core::log::{LogNamespaces, LogStore};
use walle_testkit::{MemoryLog, retention_conformance as c};

/// A fresh log as a retention root, and its view of namespace `src`.
async fn rooted(n: u32) -> (Arc<MemoryLog>, Arc<dyn LogStore>) {
    let log = Arc::new(MemoryLog::new(n));
    let view = log.open(&"src".into()).await.unwrap();
    (log, view)
}

/// A fresh log whose shared range holds `shared`.
async fn seeded(n: u32, shared: Vec<(u32, Change)>) -> Arc<MemoryLog> {
    Arc::new(MemoryLog::with_shared(n, shared))
}

async fn unadopt(log: &MemoryLog, group: &str, partition: u32) {
    log.test_unadopt(group, partition).await;
}

macro_rules! namespaces {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            c::$check(seeded).await;
        }
    )+};
}

namespaces!(
    namespace_trim_is_bounded_by_its_own_groups,
    shared_trim_waits_for_every_group,
    unconsumed_namespace_trims_to_the_given_bound,
    usage_splits_the_shared_remainder,
    replay_holds_ignore_other_namespaces,
);

#[tokio::test]
async fn unadopted_group_holds_every_namespace() {
    c::unadopted_group_holds_every_namespace(seeded, unadopt).await;
}

#[tokio::test]
async fn unadopted_group_below_the_shared_end_holds_it() {
    c::unadopted_group_below_the_shared_end_holds_it(seeded, unadopt).await;
}

#[tokio::test]
async fn replay_holds_span_the_shared_range() {
    c::replay_holds_span_the_shared_range(seeded, unadopt).await;
}

#[tokio::test]
async fn replay_holds_stop_at_keep() {
    c::replay_holds_stop_at_keep(rooted, async |log: &MemoryLog, p, start, at| {
        log.test_set_append_time(p, start, at).await
    })
    .await;
}

#[tokio::test]
async fn replay_holds_find_the_first_young_batch() {
    c::replay_holds_find_the_first_young_batch(rooted, async |log: &MemoryLog, p, start, at| {
        log.test_set_append_time(p, start, at).await
    })
    .await;
}

#[tokio::test]
async fn run_namespaces() {
    c::run_namespaces(seeded, unadopt).await;
}

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            c::$check(rooted).await;
        }
    )+};
}

conformance!(
    trim_keeps_everything_a_group_needs,
    trim_counts_floors,
    trim_with_no_groups_keeps_everything,
    trim_respects_keep,
    trim_is_bounded_by_max_batches,
    floors_only_move_up,
    raise_records_floor_raised_once,
    discards_list_by_pipeline_in_order,
    usage_reports_bytes_entries_and_age,
    forget_group_releases_retention,
    mark_orphans_keeps_first_seen,
    mark_orphans_clears_configured_groups,
    paused_group_holds_retention,
    vacuum_succeeds,
    read_only_views_report_orphans_skips_and_size,
    record_skip_is_owner_fenced,
    replay_group_holds_retention,
    replay_holds_what_it_alone_holds,
    replay_group_gets_no_floor,
);

#[tokio::test]
async fn forget_group_writes_one_audit_row() {
    c::forget_group_writes_one_audit_row(rooted, async |log| log.audit_rows().await).await;
}

#[tokio::test]
async fn run_all() {
    c::run_all(rooted).await;
}
