use walle_testkit::{MemoryLog, retention_conformance as c};

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            c::$check(async |n| MemoryLog::new(n)).await;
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
);

#[tokio::test]
async fn forget_group_writes_one_audit_row() {
    c::forget_group_writes_one_audit_row(
        async |n| MemoryLog::new(n),
        async |log| log.audit_rows().await,
    )
    .await;
}

#[tokio::test]
async fn run_all() {
    c::run_all(async |n| MemoryLog::new(n)).await;
}
