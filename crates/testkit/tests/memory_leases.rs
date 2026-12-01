use walle_testkit::lease_conformance as c;
use walle_testkit::lease_conformance::MemoryHarness;

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            c::$check(async || MemoryHarness::new()).await;
        }
    )+};
}

conformance!(
    acquire_free_lease_grants_epoch_above_clock_and_floor,
    acquire_held_lease_is_refused_until_expiry,
    released_lease_is_acquirable_at_once_with_higher_epoch,
    grant_epoch_exceeds_fencing_floor,
    renew_extends_held_and_reports_lost,
    renew_with_stale_epoch_is_lost,
    renew_returns_members_and_leases_of_its_scopes,
    leave_releases_everything_and_removes_memberships,
    withdraw_removes_memberships_and_keeps_leases,
    wait_change_wakes_on_release_and_on_join,
    concurrent_acquire_has_one_winner,
    backfill_writer_epoch_is_a_fencing_floor,
    change_between_waits_is_not_lost,
    independent_callers_do_not_hide_changes_from_each_other,
    concurrent_waiters_are_all_woken,
    renew_rejects_duplicate_scopes,
);
