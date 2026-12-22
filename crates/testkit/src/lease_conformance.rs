//! Behaviour every `LeaseStore` must have. Each check takes `make`, which must return an empty,
//! fully isolated store (for a database backend: a fresh database).
//!
//! The store's clock is the backend's business: a check moves it with [`LeaseHarness::advance`]
//! (a database backend sleeps, the memory one moves its injected clock) and sets a fencing floor
//! with [`LeaseHarness::set_floor`] (a database backend writes the fencing table the lease
//! protects).

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::task::JoinSet;
use uuid::Uuid;
use walle_core::cluster::{
    ChangeToken, ClusterView, Grant, LeaseError, LeaseName, LeaseRow, LeaseStore, MemberId,
    MemberRow, Membership, Renewal,
};

use crate::MemoryLeases;

/// A `LeaseStore` the checks can move in time and fence.
#[async_trait]
pub trait LeaseHarness: LeaseStore + 'static {
    /// Makes `d` of the store's time pass.
    async fn advance(&self, d: Duration);
    /// Records `epoch` as the highest epoch of the fencing state `name` is bounded by.
    async fn set_floor(&self, name: &LeaseName, epoch: u64);
    /// Records `epoch` as the epoch of the writer `writer` in `writer_epochs`.
    async fn set_writer_floor(&self, writer: &str, epoch: u64);
}

/// `MemoryLeases` on a clock that only [`advance`](LeaseHarness::advance) moves.
pub struct MemoryHarness {
    leases: MemoryLeases,
    clock: Arc<AtomicI64>,
}

impl MemoryHarness {
    pub fn new() -> Self {
        let clock = Arc::new(AtomicI64::new(1_700_000_000_000_000));
        let read = clock.clone();
        Self {
            leases: MemoryLeases::with_clock(Arc::new(move || read.load(Ordering::SeqCst))),
            clock,
        }
    }
}

impl Default for MemoryHarness {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl LeaseHarness for MemoryHarness {
    async fn advance(&self, d: Duration) {
        let micros = i64::try_from(d.as_micros()).unwrap();
        self.clock.fetch_add(micros, Ordering::SeqCst);
    }

    async fn set_floor(&self, name: &LeaseName, epoch: u64) {
        self.leases.set_floor(name, epoch);
    }

    async fn set_writer_floor(&self, writer: &str, epoch: u64) {
        self.leases.set_writer_floor(writer, epoch);
    }
}

#[async_trait]
impl LeaseStore for MemoryHarness {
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

fn member(n: u128) -> MemberId {
    MemberId(Uuid::from_u128(n))
}

fn reader(source: &str) -> LeaseName {
    LeaseName::Reader {
        source: source.into(),
    }
}

fn partition(pipeline: &str, p: u32) -> LeaseName {
    LeaseName::Partition {
        pipeline: pipeline.into(),
        partition: p,
    }
}

fn membership(scope: &str, items: &[&str], digest: &str) -> Membership {
    Membership {
        scope: scope.into(),
        items: items.iter().map(|s| (*s).into()).collect(),
        digest: digest.into(),
    }
}

const TTL: Duration = Duration::from_secs(1);
/// Past `TTL`, with room for the clock of a database on another host.
const PAST_TTL: Duration = Duration::from_millis(1300);

async fn lease_row<R: LeaseStore>(store: &R, name: &LeaseName) -> Option<LeaseRow> {
    let key = name.as_key();
    store
        .list()
        .await
        .unwrap()
        .leases
        .into_iter()
        .find(|l| l.name == key)
}

async fn grant<R: LeaseStore>(store: &R, m: &MemberId, name: &LeaseName) -> u64 {
    store
        .try_acquire(m, name, TTL)
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("{name:?} is free"))
        .epoch
}

pub async fn acquire_free_lease_grants_epoch_above_clock_and_floor<R: LeaseHarness>(
    make: impl AsyncFn() -> R,
) {
    let store = make().await;
    let now_millis = store.list().await.unwrap().now / 1000;
    let a = member(1);
    let name = reader("main");
    let granted = store
        .try_acquire(&a, &name, TTL)
        .await
        .unwrap()
        .expect("a free lease is granted");
    assert_eq!(granted.name, name);
    assert_eq!(granted.ttl, TTL);
    let epoch = i64::try_from(granted.epoch).unwrap();
    assert!(
        epoch >= now_millis,
        "epoch {epoch} is above the clock {now_millis}"
    );
    let after = store.list().await.unwrap().now / 1000;
    assert!(
        epoch <= after,
        "epoch {epoch} is the clock, not beyond it ({after})"
    );

    let row = lease_row(&store, &name).await.expect("the row exists");
    assert_eq!(row.holder, Some(a));
    assert_eq!(row.epoch, granted.epoch);
    assert!(row.expires_at > row.acquired_at, "{row:?}");

    // A floor above the clock wins over the clock.
    let fenced = partition("orders", 0);
    store.set_floor(&fenced, 1_000_000_000_000_000).await;
    assert_eq!(grant(&store, &a, &fenced).await, 1_000_000_000_000_001);
}

/// A reader lease is fenced by the source's backfill writer as well as its reader.
pub async fn backfill_writer_epoch_is_a_fencing_floor<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    let store = make().await;
    let floor = 2_000_000_000_000_000;
    store.set_writer_floor("backfill:main", floor).await;
    assert_eq!(grant(&store, &member(1), &reader("main")).await, floor + 1);
    // Another source is not bounded by it.
    let other = grant(&store, &member(1), &reader("other")).await;
    assert!(other < floor, "{other}");
}

pub async fn acquire_held_lease_is_refused_until_expiry<R: LeaseHarness>(
    make: impl AsyncFn() -> R,
) {
    let store = make().await;
    let (a, b) = (member(1), member(2));
    let name = reader("main");
    let first = grant(&store, &a, &name).await;
    assert!(store.try_acquire(&b, &name, TTL).await.unwrap().is_none());
    // The holder is refused too: it renews instead.
    assert!(store.try_acquire(&a, &name, TTL).await.unwrap().is_none());
    assert_eq!(lease_row(&store, &name).await.unwrap().holder, Some(a));

    store.advance(PAST_TTL).await;
    let second = grant(&store, &b, &name).await;
    assert!(second > first, "{second} > {first}");
    assert_eq!(lease_row(&store, &name).await.unwrap().holder, Some(b));
}

pub async fn released_lease_is_acquirable_at_once_with_higher_epoch<R: LeaseHarness>(
    make: impl AsyncFn() -> R,
) {
    let store = make().await;
    let (a, b) = (member(1), member(2));
    let name = partition("orders", 1);
    let first = grant(&store, &a, &name).await;

    // Only the holder at that epoch can release.
    store.release(&b, &name, first).await.unwrap();
    store.release(&a, &name, first + 1).await.unwrap();
    assert!(store.try_acquire(&b, &name, TTL).await.unwrap().is_none());

    store.release(&a, &name, first).await.unwrap();
    let row = lease_row(&store, &name).await.unwrap();
    assert_eq!((row.holder, row.epoch), (None, first), "{row:?}");
    let second = grant(&store, &b, &name).await;
    assert!(second > first, "{second} > {first}");
    // Releasing what is not held is not an error.
    store.release(&a, &name, first).await.unwrap();
}

pub async fn grant_epoch_exceeds_fencing_floor<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    let store = make().await;
    let (a, b) = (member(1), member(2));
    let floor = 1_000_000_000_000_000;
    let replay = LeaseName::Replay {
        id: "rp-7-4f2a9c1e".into(),
    };
    for name in [partition("orders", 0), reader("main"), replay] {
        store.set_floor(&name, floor).await;
        let first = grant(&store, &a, &name).await;
        assert_eq!(first, floor + 1, "{name:?}");
        store.release(&a, &name, first).await.unwrap();
        assert_eq!(grant(&store, &b, &name).await, floor + 2, "{name:?}");
    }
}

pub async fn renew_extends_held_and_reports_lost<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    let store = make().await;
    let (a, b) = (member(1), member(2));
    let (x, y) = (partition("orders", 0), partition("orders", 1));
    let (ex, ey) = (grant(&store, &a, &x).await, grant(&store, &a, &y).await);

    let before = lease_row(&store, &x).await.unwrap().expires_at;
    store.advance(Duration::from_millis(400)).await;
    let renewal = store
        .renew(&a, &[(x.clone(), ex), (y.clone(), ey)], &[], TTL)
        .await
        .unwrap();
    assert_eq!(renewal.renewed, vec![x.clone(), y.clone()]);
    assert!(renewal.lost.is_empty(), "{renewal:?}");
    let renewed = lease_row(&store, &x).await.unwrap();
    assert!(renewed.expires_at > before, "{renewed:?} vs {before}");
    assert_eq!(renewed.epoch, ex);
    assert_eq!(renewed.holder, Some(a));
    let row = renewal
        .leases
        .iter()
        .find(|l| l.name == x.as_key())
        .unwrap();
    assert_eq!(row, &renewed, "the returned view has the extension");

    // X expires and B takes it; Y is still A's (expired, but nobody took it).
    store.advance(PAST_TTL).await;
    let eb = grant(&store, &b, &x).await;
    assert!(eb > ex);
    let renewal = store
        .renew(&a, &[(x.clone(), ex), (y.clone(), ey)], &[], TTL)
        .await
        .unwrap();
    assert_eq!(renewal.lost, vec![x.clone()], "{renewal:?}");
    assert_eq!(renewal.renewed, vec![y.clone()]);
    assert_eq!(lease_row(&store, &x).await.unwrap().holder, Some(b));
}

pub async fn renew_with_stale_epoch_is_lost<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    let store = make().await;
    let (a, b) = (member(1), member(2));
    let x = reader("main");
    let epoch = grant(&store, &a, &x).await;
    for wrong in [epoch - 1, epoch + 1] {
        let r = store
            .renew(&a, &[(x.clone(), wrong)], &[], TTL)
            .await
            .unwrap();
        assert_eq!(
            (r.renewed.len(), r.lost.clone()),
            (0, vec![x.clone()]),
            "{wrong}"
        );
    }
    // Someone else's lease at the right epoch is lost as well.
    let r = store
        .renew(&b, &[(x.clone(), epoch)], &[], TTL)
        .await
        .unwrap();
    assert_eq!(r.lost, vec![x.clone()]);
    // Unknown leases are lost.
    let r = store
        .renew(&a, &[(reader("other"), 5)], &[], TTL)
        .await
        .unwrap();
    assert_eq!(r.lost, vec![reader("other")]);
    // The failed renewals changed nothing.
    let row = lease_row(&store, &x).await.unwrap();
    assert_eq!((row.holder, row.epoch), (Some(a), epoch));
    let r = store
        .renew(&a, &[(x.clone(), epoch)], &[], TTL)
        .await
        .unwrap();
    assert_eq!(r.renewed, vec![x]);
}

fn scope_rows<'a>(rows: &'a [MemberRow], scope: &str) -> Vec<&'a MemberRow> {
    rows.iter().filter(|m| m.scope == scope).collect()
}

pub async fn renew_returns_members_and_leases_of_its_scopes<R: LeaseHarness>(
    make: impl AsyncFn() -> R,
) {
    let store = make().await;
    let (a, b, c) = (member(1), member(2), member(3));
    let x = partition("orders", 0);
    let ex = grant(&store, &a, &x).await;

    // With nothing held, memberships are still upserted and the view returned.
    let r = store
        .renew(
            &a,
            &[],
            &[membership("workers:orders", &["w1", "w2"], "d1")],
            TTL,
        )
        .await
        .unwrap();
    assert!(r.renewed.is_empty() && r.lost.is_empty());
    assert_eq!(r.members.len(), 1, "{r:?}");
    let first = r.members[0].clone();
    assert_eq!(first.member, a);
    assert_eq!(first.scope, "workers:orders");
    assert_eq!(first.items, vec!["w1".to_string(), "w2".to_string()]);
    assert_eq!(first.digest, "d1");
    assert!(
        first.expires_at > r.now && first.joined_at <= r.now,
        "{first:?} {}",
        r.now
    );
    let held = r
        .leases
        .iter()
        .find(|l| l.name == x.as_key())
        .expect("leases are listed");
    assert_eq!((held.holder, held.epoch), (Some(a), ex));

    // Others join; the view has only the scopes of the renewing member.
    store
        .renew(&c, &[], &[membership("workers:billing", &["w"], "dc")], TTL)
        .await
        .unwrap();
    let r = store
        .renew(&b, &[], &[membership("workers:orders", &["w3"], "d2")], TTL)
        .await
        .unwrap();
    assert_eq!(scope_rows(&r.members, "workers:orders").len(), 2, "{r:?}");
    assert!(
        scope_rows(&r.members, "workers:billing").is_empty(),
        "{r:?}"
    );
    let ids: Vec<MemberId> = r.members.iter().map(|m| m.member).collect();
    assert_eq!(ids, vec![a, b], "ordered by scope then member");

    // Two scopes at once.
    let r = store
        .renew(
            &b,
            &[],
            &[
                membership("workers:orders", &["w3", "w4"], "d3"),
                membership("workers:billing", &[], "d4"),
            ],
            TTL,
        )
        .await
        .unwrap();
    assert_eq!(r.members.len(), 4, "{r:?}");
    let mine = r
        .members
        .iter()
        .find(|m| m.member == b && m.scope == "workers:orders")
        .unwrap();
    assert_eq!(mine.items, vec!["w3".to_string(), "w4".to_string()]);
    assert_eq!(mine.digest, "d3");
    let empty = r
        .members
        .iter()
        .find(|m| m.member == b && m.scope == "workers:billing")
        .unwrap();
    assert!(empty.items.is_empty());

    // A renewal keeps `joined_at`, replaces items and digest, and extends the expiry.
    store.advance(Duration::from_millis(300)).await;
    let r = store
        .renew(&a, &[], &[membership("workers:orders", &["w9"], "d9")], TTL)
        .await
        .unwrap();
    let again = r.members.iter().find(|m| m.member == a).unwrap();
    assert_eq!(again.joined_at, first.joined_at);
    assert!(again.expires_at > first.expires_at, "{again:?} {first:?}");
    assert_eq!(
        (again.items.clone(), again.digest.clone()),
        (vec!["w9".to_string()], "d9".to_string())
    );
}

pub async fn leave_releases_everything_and_removes_memberships<R: LeaseHarness>(
    make: impl AsyncFn() -> R,
) {
    let store = make().await;
    let (a, b) = (member(1), member(2));
    let (x, y) = (partition("orders", 0), reader("main"));
    let (ex, ey) = (grant(&store, &a, &x).await, grant(&store, &a, &y).await);
    let kept = reader("kept");
    grant(&store, &b, &kept).await;
    store
        .renew(
            &a,
            &[],
            &[
                membership("workers:orders", &["w"], "d"),
                membership("readers:main", &[], "d"),
            ],
            TTL,
        )
        .await
        .unwrap();
    store
        .renew(&b, &[], &[membership("workers:orders", &["w"], "d")], TTL)
        .await
        .unwrap();

    store.leave(&a).await.unwrap();
    let view = store.list().await.unwrap();
    assert_eq!(view.members.len(), 1, "{view:?}");
    assert_eq!(view.members[0].member, b);
    for (name, epoch) in [(&x, ex), (&y, ey)] {
        let row = lease_row(&store, name).await.unwrap();
        assert_eq!((row.holder, row.epoch), (None, epoch), "{row:?}");
        assert!(row.expires_at <= view.now, "{row:?}");
    }
    assert_eq!(lease_row(&store, &kept).await.unwrap().holder, Some(b));
    // The released leases are free at once, at higher epochs.
    assert!(grant(&store, &b, &x).await > ex);
    assert!(grant(&store, &b, &y).await > ey);
    // Leaving again, or without ever joining, is not an error.
    store.leave(&a).await.unwrap();
    store.leave(&member(99)).await.unwrap();
}

pub async fn withdraw_removes_memberships_and_keeps_leases<R: LeaseHarness>(
    make: impl AsyncFn() -> R,
) {
    let store = make().await;
    let (a, b) = (member(1), member(2));
    let x = partition("orders", 0);
    let ex = grant(&store, &a, &x).await;
    let scope = [membership("workers:orders", &["w"], "d")];
    store.renew(&a, &[], &scope, TTL).await.unwrap();
    store.renew(&b, &[], &scope, TTL).await.unwrap();
    drain(&store).await;

    let token = store.change_token();
    store.withdraw(&a).await.unwrap();
    assert!(
        store
            .wait_change(token, Duration::from_secs(10))
            .await
            .unwrap(),
        "withdraw wakes wait_change"
    );
    let view = store.list().await.unwrap();
    assert_eq!(view.members.len(), 1, "{view:?}");
    assert_eq!(view.members[0].member, b);
    // The lease stays held, renewable with no memberships, and refused to others.
    let r = store.renew(&a, &[(x.clone(), ex)], &[], TTL).await.unwrap();
    assert_eq!(r.renewed, vec![x.clone()]);
    let row = lease_row(&store, &x).await.unwrap();
    assert_eq!((row.holder, row.epoch), (Some(a), ex), "{row:?}");
    assert!(store.try_acquire(&b, &x, TTL).await.unwrap().is_none());
    assert!(
        store
            .list()
            .await
            .unwrap()
            .members
            .iter()
            .all(|m| m.member != a)
    );
    // Then released as usual; withdrawing again, or without memberships, is not an error.
    store.release(&a, &x, ex).await.unwrap();
    assert!(grant(&store, &b, &x).await > ex);
    store.withdraw(&a).await.unwrap();
    store.withdraw(&member(99)).await.unwrap();
}

/// Waits until nothing changes for a moment, so notifications still in flight have landed.
async fn drain<R: LeaseStore>(store: &R) {
    loop {
        let token = store.change_token();
        if !store
            .wait_change(token, Duration::from_millis(300))
            .await
            .unwrap()
        {
            return;
        }
    }
}

pub async fn wait_change_wakes_on_release_and_on_join<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    let store = Arc::new(make().await);
    let (a, b) = (member(1), member(2));
    // Without a change, it times out.
    let token = store.change_token();
    assert!(
        !store
            .wait_change(token, Duration::from_millis(200))
            .await
            .unwrap()
    );

    let name = reader("main");
    let epoch = grant(&*store, &a, &name).await;
    store
        .renew(&a, &[], &[membership("readers:main", &[], "d")], TTL)
        .await
        .unwrap();

    for step in ["release", "join", "leave"] {
        drain(&*store).await;
        let token = store.change_token();
        let waiting = {
            let store = store.clone();
            tokio::spawn(async move { store.wait_change(token, Duration::from_secs(20)).await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        let started = tokio::time::Instant::now();
        match step {
            "release" => store.release(&a, &name, epoch).await.unwrap(),
            "join" => {
                store
                    .renew(&b, &[], &[membership("readers:main", &[], "d")], TTL)
                    .await
                    .unwrap();
            }
            _ => store.leave(&b).await.unwrap(),
        }
        let woke = tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .unwrap_or_else(|_| panic!("wait_change did not wake on {step}"))
            .unwrap()
            .unwrap();
        assert!(woke, "{step}");
        assert!(started.elapsed() < Duration::from_secs(10), "{step}");
    }
}

/// A change after the token was taken is not slept through, however the wait comes after it; a
/// change before the token is not reported; a renewal of an existing membership is no change.
pub async fn change_between_waits_is_not_lost<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    let store = make().await;
    let (a, b) = (member(1), member(2));
    let name = reader("main");
    let epoch = grant(&store, &a, &name).await;
    let scope = [membership("workers:orders", &["w"], "d")];
    drain(&store).await;

    // Token, read, then the change, then the wait: the wait returns at once.
    let view = store.list().await.unwrap();
    store.release(&a, &name, epoch).await.unwrap();
    let started = tokio::time::Instant::now();
    assert!(
        store
            .wait_change(view.token, Duration::from_secs(10))
            .await
            .unwrap()
    );
    assert!(started.elapsed() < Duration::from_secs(5));

    // The change came before the token: nothing to report.
    drain(&store).await;
    let view = store.list().await.unwrap();
    assert!(
        !store
            .wait_change(view.token, Duration::from_millis(500))
            .await
            .unwrap()
    );

    // `renew` returns a token as well; a join is a change after it.
    let renewal = store.renew(&b, &[], &scope, TTL).await.unwrap();
    assert!(
        store
            .wait_change(renewal.token, Duration::from_secs(10))
            .await
            .unwrap()
    );
    drain(&store).await;
    let token = store.change_token();
    store.leave(&b).await.unwrap();
    assert!(
        store
            .wait_change(token, Duration::from_secs(10))
            .await
            .unwrap()
    );

    // Renewing an existing membership notifies nobody.
    store.renew(&b, &[], &scope, TTL).await.unwrap();
    drain(&store).await;
    let renewal = store.renew(&b, &[], &scope, TTL).await.unwrap();
    assert!(
        !store
            .wait_change(renewal.token, Duration::from_millis(500))
            .await
            .unwrap()
    );
}

/// One caller reading and waiting repeatedly never hides a change from another caller's token.
pub async fn independent_callers_do_not_hide_changes_from_each_other<R: LeaseHarness>(
    make: impl AsyncFn() -> R,
) {
    let store = make().await;
    let a = member(1);
    let name = reader("main");
    let epoch = grant(&store, &a, &name).await;
    drain(&store).await;

    let (token_a, token_b) = (store.change_token(), store.change_token());
    store.release(&a, &name, epoch).await.unwrap();
    // Caller A sees the change, reads the view and waits again: nothing newer.
    assert!(
        store
            .wait_change(token_a, Duration::from_secs(10))
            .await
            .unwrap()
    );
    let view = store.list().await.unwrap();
    assert!(
        !store
            .wait_change(view.token, Duration::from_millis(300))
            .await
            .unwrap()
    );
    store.renew(&a, &[], &[], TTL).await.unwrap();
    // Caller B's token predates the change: it still sees it, at once.
    let started = tokio::time::Instant::now();
    assert!(
        store
            .wait_change(token_b, Duration::from_secs(10))
            .await
            .unwrap()
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}

/// Every concurrent waiter is woken by one change.
pub async fn concurrent_waiters_are_all_woken<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    let store = Arc::new(make().await);
    let a = member(1);
    let name = reader("main");
    let epoch = grant(&*store, &a, &name).await;
    drain(&*store).await;
    let waiting: Vec<_> = (0..3)
        .map(|_| {
            let store = store.clone();
            let token = store.change_token();
            tokio::spawn(async move { store.wait_change(token, Duration::from_secs(10)).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    store.release(&a, &name, epoch).await.unwrap();
    for w in waiting {
        assert!(w.await.unwrap().unwrap());
    }
}

/// Memberships with a scope twice are rejected before anything is written.
pub async fn renew_rejects_duplicate_scopes<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    let store = make().await;
    let result = store
        .renew(
            &member(1),
            &[],
            &[membership("s", &[], "d1"), membership("s", &["x"], "d2")],
            TTL,
        )
        .await;
    assert!(matches!(result, Err(LeaseError::DuplicateScope(s)) if s == "s"));
    assert!(store.list().await.unwrap().members.is_empty());
}

pub async fn concurrent_acquire_has_one_winner<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    let store = Arc::new(make().await);
    let name = partition("orders", 0);
    let mut tasks = JoinSet::new();
    for n in 1..=16u128 {
        let (store, name) = (store.clone(), name.clone());
        tasks.spawn(async move { store.try_acquire(&member(n), &name, TTL).await });
    }
    let mut winners = Vec::new();
    while let Some(done) = tasks.join_next().await {
        let result: Result<_, LeaseError> = done.unwrap();
        if let Some(grant) = result.unwrap() {
            winners.push(grant);
        }
    }
    assert_eq!(winners.len(), 1, "{winners:?}");
    let row = lease_row(&*store, &name).await.unwrap();
    assert_eq!(row.epoch, winners[0].epoch);
    assert!(row.holder.is_some());
}

pub async fn run_all<R: LeaseHarness>(make: impl AsyncFn() -> R) {
    acquire_free_lease_grants_epoch_above_clock_and_floor(&make).await;
    acquire_held_lease_is_refused_until_expiry(&make).await;
    released_lease_is_acquirable_at_once_with_higher_epoch(&make).await;
    grant_epoch_exceeds_fencing_floor(&make).await;
    renew_extends_held_and_reports_lost(&make).await;
    renew_with_stale_epoch_is_lost(&make).await;
    renew_returns_members_and_leases_of_its_scopes(&make).await;
    leave_releases_everything_and_removes_memberships(&make).await;
    withdraw_removes_memberships_and_keeps_leases(&make).await;
    wait_change_wakes_on_release_and_on_join(&make).await;
    concurrent_acquire_has_one_winner(&make).await;
    backfill_writer_epoch_is_a_fencing_floor(&make).await;
    change_between_waits_is_not_lost(&make).await;
    independent_callers_do_not_hide_changes_from_each_other(&make).await;
    concurrent_waiters_are_all_woken(&make).await;
    renew_rejects_duplicate_scopes(&make).await;
}
