//! `PgLeases` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test leases_postgres -- --ignored`.
//!
//! Every store `make` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgPoolOptions};
use walle_core::cluster::{
    ChangeToken, ClusterView, FencingFloor, Grant, LeaseError, LeaseName, LeaseStore, MemberId,
    Membership, Renewal,
};
use walle_log_sql::PgLeases;
use walle_testkit::lease_conformance::{self as c, LeaseHarness};
use walle_testkit::pg::PgContainer;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

/// A `PgLeases` that moves in time by sleeping and is fenced by writing the fencing tables.
struct Harness {
    leases: PgLeases,
    pool: PgPool,
}

async fn fresh_store(pg: &PgContainer) -> Harness {
    let name = format!("leases_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    let pool = PgPoolOptions::new()
        .connect(&pg.url(&name))
        .await
        .expect("connect");
    let leases = PgLeases::from_pool(pool.clone())
        .await
        .expect("PgLeases::from_pool");
    Harness { leases, pool }
}

#[async_trait]
impl LeaseHarness for Harness {
    async fn advance(&self, d: Duration) {
        tokio::time::sleep(d).await;
    }

    async fn set_writer_floor(&self, writer: &str, epoch: u64) {
        sqlx::query(
            "INSERT INTO walle.writer_epochs (writer, epoch) VALUES ($1, $2) \
             ON CONFLICT (writer) DO UPDATE SET epoch = excluded.epoch",
        )
        .bind(writer)
        .bind(i64::try_from(epoch).unwrap())
        .execute(&self.pool)
        .await
        .unwrap();
    }

    async fn set_floor(&self, name: &LeaseName, epoch: u64) {
        let epoch = i64::try_from(epoch).unwrap();
        match name.fencing_floor() {
            FencingFloor::Writers(writers) => {
                self.set_writer_floor(&writers[0], epoch as u64).await
            }
            FencingFloor::Consumer { group, partition } => {
                sqlx::query(
                    "INSERT INTO walle.consumer_offsets (grp, partition, next_offset, epoch, member) \
                     VALUES ($1, $2, 0, $3, 'test') \
                     ON CONFLICT (grp, partition) DO UPDATE SET epoch = excluded.epoch",
                )
                .bind(group)
                .bind(i32::try_from(partition).unwrap())
                .bind(epoch)
                .execute(&self.pool)
                .await
                .unwrap();
            }
        }
    }
}

#[async_trait]
impl LeaseStore for Harness {
    async fn try_acquire(
        &self,
        member: &MemberId,
        name: &LeaseName,
        ttl: Duration,
    ) -> Result<Option<Grant>, LeaseError> {
        self.leases.try_acquire(member, name, ttl).await
    }

    async fn renew(
        &self,
        member: &MemberId,
        held: &[(LeaseName, u64)],
        memberships: &[Membership],
        ttl: Duration,
    ) -> Result<Renewal, LeaseError> {
        self.leases.renew(member, held, memberships, ttl).await
    }

    async fn release(
        &self,
        member: &MemberId,
        name: &LeaseName,
        epoch: u64,
    ) -> Result<(), LeaseError> {
        self.leases.release(member, name, epoch).await
    }

    async fn withdraw(&self, member: &MemberId) -> Result<(), LeaseError> {
        self.leases.withdraw(member).await
    }

    async fn leave(&self, member: &MemberId) -> Result<(), LeaseError> {
        self.leases.leave(member).await
    }

    async fn list(&self) -> Result<ClusterView, LeaseError> {
        self.leases.list().await
    }

    fn change_token(&self) -> ChangeToken {
        self.leases.change_token()
    }

    async fn wait_change(&self, since: ChangeToken, timeout: Duration) -> Result<bool, LeaseError> {
        self.leases.wait_change(since, timeout).await
    }
}

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async || fresh_store(&pg).await).await;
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

/// `cluster_view` (read-only, no listener) reads the same rows as the store's `list`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn cluster_view_reads_what_list_reads() {
    let pg = PgContainer::start().await;
    let h = fresh_store(&pg).await;
    let member = MemberId(uuid::Uuid::from_u128(7));
    let name = LeaseName::Partition {
        pipeline: "orders".into(),
        partition: 1,
    };
    let grant = h
        .leases
        .try_acquire(&member, &name, Duration::from_secs(10))
        .await
        .unwrap()
        .expect("granted");
    h.leases
        .renew(
            &member,
            &[(name.clone(), grant.epoch)],
            &[Membership {
                scope: "workers:orders".into(),
                items: vec!["0".into(), "1".into()],
                digest: "d".into(),
            }],
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    let listed = h.leases.list().await.unwrap();
    let read = walle_log_sql::cluster_view(&h.pool).await.unwrap();
    assert_eq!(read.members, listed.members);
    assert_eq!(read.leases, listed.leases);
    assert_eq!(read.leases.len(), 1);
    assert_eq!(read.leases[0].holder, Some(member));
    assert_eq!(read.members[0].items, ["0", "1"]);
    assert!(read.now >= listed.now);
}
