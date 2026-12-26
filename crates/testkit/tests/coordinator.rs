//! The coordinator against `MemoryLeases`, on tokio's paused clock. The store's clock follows
//! tokio's, so lease expiry, guard deadlines and the coordinator's timers share one timeline.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use walle_core::cluster::{
    ChangeToken, ClusterSettings, ClusterView, Coordinator, CoordinatorHandle, CoordinatorObserver,
    Grant, LeaseError, LeaseEvent, LeaseGuard, LeaseName, LeaseStore, ManualClock, MemberId,
    Membership, Renewal, ScopeKind, ScopeSpec, TokioClock,
};
use walle_testkit::{GatedLeases, MemoryLeases};

const TTL: Duration = Duration::from_secs(10);
const RENEW: Duration = Duration::from_secs(2);
const MARGIN: Duration = Duration::from_secs(2);
const SHUTDOWN: Duration = Duration::from_secs(5);
const WORKERS: &str = "workers:p";

fn settings() -> ClusterSettings {
    ClusterSettings {
        lease_ttl: TTL,
        renew_interval: RENEW,
        safety_margin: MARGIN,
        shutdown_timeout: SHUTDOWN,
    }
}

/// A store on tokio's (paused) clock, in unix microseconds.
fn store() -> Arc<MemoryLeases> {
    let start = Instant::now();
    let base: i64 = 1_800_000_000_000_000;
    Arc::new(MemoryLeases::with_clock(Arc::new(move || {
        base + i64::try_from(start.elapsed().as_micros()).unwrap()
    })))
}

fn mid(n: u128) -> MemberId {
    MemberId(Uuid::from_u128(n + 1))
}

fn partitions() -> ScopeSpec {
    ScopeSpec {
        scope: WORKERS.into(),
        items: (0..16).map(|p| p.to_string()).collect(),
        kind: ScopeKind::Partitions {
            pipeline: "p".into(),
        },
        digest: "d".into(),
    }
}

fn readers(sources: &[&str]) -> ScopeSpec {
    ScopeSpec {
        scope: "readers".into(),
        items: sources.iter().map(|s| (*s).to_string()).collect(),
        kind: ScopeKind::Readers,
        digest: "d".into(),
    }
}

fn partition(p: u32) -> LeaseName {
    LeaseName::Partition {
        pipeline: "p".into(),
        partition: p,
    }
}

struct Member {
    handle: CoordinatorHandle,
    join: JoinHandle<()>,
    stop: CancellationToken,
    clock: Arc<ManualClock>,
    workers: Vec<JoinHandle<()>>,
}

impl Member {
    fn spawn(store: Arc<dyn LeaseStore>, n: u128, scope: ScopeSpec, auto_release: bool) -> Self {
        let stop = CancellationToken::new();
        let clock = Arc::new(ManualClock::new());
        let name = scope.scope.clone();
        let (handle, join) = Coordinator::spawn_with_clock(
            store,
            mid(n),
            settings(),
            vec![scope],
            stop.clone(),
            clock.clone(),
        )
        .unwrap();
        let workers = if auto_release {
            vec![auto_release_worker(handle.clone(), &name)]
        } else {
            Vec::new()
        };
        Self {
            handle,
            join,
            stop,
            clock,
            workers,
        }
    }

    fn held(&self, scope: &str) -> BTreeSet<String> {
        self.handle
            .subscribe(scope)
            .borrow()
            .keys()
            .cloned()
            .collect()
    }

    fn guards(&self, scope: &str) -> Vec<LeaseGuard> {
        self.handle
            .subscribe(scope)
            .borrow()
            .values()
            .cloned()
            .collect()
    }

    /// Kills the coordinator and its workers without `leave`.
    fn crash(&self) {
        self.join.abort();
        for w in &self.workers {
            w.abort();
        }
    }
}

/// An item task that adopts each guard, stops at its next boundary (at once) when revoked, and
/// releases.
fn auto_release_worker(handle: CoordinatorHandle, scope: &str) -> JoinHandle<()> {
    let mut rx = handle.subscribe(scope);
    tokio::spawn(async move {
        let mut seen = BTreeSet::new();
        loop {
            let guards: Vec<LeaseGuard> = rx.borrow_and_update().values().cloned().collect();
            for g in guards {
                if seen.insert((g.name().clone(), g.epoch())) && g.adopt() {
                    let h = handle.clone();
                    tokio::spawn(async move {
                        tokio::select! {
                            () = g.revoked() => h.release(g.name(), g.epoch()),
                            () = g.lost() => {}
                        }
                    });
                }
            }
            if rx.changed().await.is_err() {
                break;
            }
        }
    })
}

/// Polls `cond` every 10 ms; panics after `timeout`. Returns the time waited.
async fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> Duration {
    let start = Instant::now();
    while !cond() {
        assert!(
            start.elapsed() < timeout,
            "condition not met in {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    start.elapsed()
}

fn disjoint_cover(sets: &[BTreeSet<String>], n: usize) -> bool {
    let total: usize = sets.iter().map(BTreeSet::len).sum();
    let union: BTreeSet<&String> = sets.iter().flatten().collect();
    total == n && union.len() == n
}

/// A `MemoryLeases` whose calls can be delayed or made to fail, recording when each was sent.
struct FaultyStore {
    inner: Arc<MemoryLeases>,
    fail_renew: AtomicBool,
    /// Fail every renewal once a grant succeeded.
    fail_renew_after_grant: AtomicBool,
    renew_delay: Mutex<Duration>,
    acquire_delay: Mutex<Duration>,
    renew_sent: Mutex<Vec<(Instant, bool)>>,
    acquire_sent: Mutex<Vec<Instant>>,
}

impl FaultyStore {
    fn new(inner: Arc<MemoryLeases>) -> Self {
        Self {
            inner,
            fail_renew: AtomicBool::new(false),
            fail_renew_after_grant: AtomicBool::new(false),
            renew_delay: Mutex::new(Duration::ZERO),
            acquire_delay: Mutex::new(Duration::ZERO),
            renew_sent: Mutex::new(Vec::new()),
            acquire_sent: Mutex::new(Vec::new()),
        }
    }

    /// Send time of the last renewal that succeeded.
    fn last_good_renew(&self) -> Option<Instant> {
        let sent = self.renew_sent.lock().unwrap();
        sent.iter().rev().find(|(_, ok)| *ok).map(|(t, _)| *t)
    }
}

#[async_trait]
impl LeaseStore for FaultyStore {
    async fn try_acquire(
        &self,
        member: &MemberId,
        name: &LeaseName,
        ttl: Duration,
    ) -> Result<Option<Grant>, LeaseError> {
        self.acquire_sent.lock().unwrap().push(Instant::now());
        let delay = *self.acquire_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        let grant = self.inner.try_acquire(member, name, ttl).await;
        if matches!(grant, Ok(Some(_))) && self.fail_renew_after_grant.load(Ordering::SeqCst) {
            self.fail_renew.store(true, Ordering::SeqCst);
        }
        grant
    }

    async fn renew(
        &self,
        member: &MemberId,
        held: &[(LeaseName, u64)],
        memberships: &[Membership],
        ttl: Duration,
    ) -> Result<Renewal, LeaseError> {
        let sent = Instant::now();
        let delay = *self.renew_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        if self.fail_renew.load(Ordering::SeqCst) {
            self.renew_sent.lock().unwrap().push((sent, false));
            return Err(LeaseError::Backend("injected".into()));
        }
        let r = self.inner.renew(member, held, memberships, ttl).await;
        self.renew_sent.lock().unwrap().push((sent, r.is_ok()));
        r
    }

    async fn release(
        &self,
        member: &MemberId,
        name: &LeaseName,
        epoch: u64,
    ) -> Result<(), LeaseError> {
        self.inner.release(member, name, epoch).await
    }

    async fn withdraw(&self, member: &MemberId) -> Result<(), LeaseError> {
        self.inner.withdraw(member).await
    }

    async fn leave(&self, member: &MemberId) -> Result<(), LeaseError> {
        self.inner.leave(member).await
    }

    async fn list(&self) -> Result<ClusterView, LeaseError> {
        self.inner.list().await
    }

    fn change_token(&self) -> ChangeToken {
        self.inner.change_token()
    }

    async fn wait_change(&self, since: ChangeToken, timeout: Duration) -> Result<bool, LeaseError> {
        self.inner.wait_change(since, timeout).await
    }
}

/// Time slack for timer rounding (tokio timers have millisecond resolution).
const SLACK: Duration = Duration::from_millis(5);

#[tokio::test(start_paused = true)]
async fn guard_expires_at_send_time_plus_ttl_minus_margin() {
    let store = Arc::new(FaultyStore::new(store()));
    *store.acquire_delay.lock().unwrap() = Duration::from_secs(3);
    // Once granted, renewals fail, so the deadline stays the acquisition's.
    store.fail_renew_after_grant.store(true, Ordering::SeqCst);
    let member = Member::spawn(store.clone(), 0, readers(&["main"]), false);
    wait_until(Duration::from_secs(10), || {
        !member.held("readers").is_empty()
    })
    .await;
    let guard = member.guards("readers").remove(0);
    let sent = *store.acquire_sent.lock().unwrap().last().unwrap();
    let deadline = sent + TTL - MARGIN;
    // The grant took 3 s: the deadline counts from the send, not from the reply.
    assert_eq!(Instant::now() + guard.remaining(), deadline);
    assert!(guard.is_valid());
    guard.lost().await;
    let at = Instant::now();
    assert!(
        at >= deadline && at <= deadline + SLACK,
        "{:?}",
        at - deadline
    );
    assert!(!guard.is_valid());
}

#[tokio::test(start_paused = true)]
async fn renewal_failure_lets_guards_self_fence_at_deadline() {
    let store = Arc::new(FaultyStore::new(store()));
    *store.renew_delay.lock().unwrap() = Duration::from_secs(1);
    let member = Member::spawn(store.clone(), 0, partitions(), false);
    wait_until(Duration::from_secs(10), || member.held(WORKERS).len() == 16).await;
    let guards = member.guards(WORKERS);
    let old_epoch = guards[0].epoch();
    // Let a few renewals succeed, then fail every renewal.
    tokio::time::sleep(Duration::from_secs(7)).await;
    store.fail_renew.store(true, Ordering::SeqCst);
    // The guards keep running while renewals fail...
    tokio::time::sleep(Duration::from_secs(3)).await;
    let last_good = store.last_good_renew().unwrap();
    let deadline = last_good + TTL - MARGIN;
    assert!(Instant::now() < deadline);
    assert!(guards.iter().all(LeaseGuard::is_valid));
    // ...and fence themselves at the last good renewal's send time + ttl - margin.
    guards[0].lost().await;
    let at = Instant::now();
    assert!(
        at >= deadline && at <= deadline + SLACK,
        "{:?}",
        at - deadline
    );
    assert!(guards.iter().all(|g| !g.is_valid()));
    // Retries happen with backoff meanwhile; they never resurrect the lost guards.
    let failures = store
        .renew_sent
        .lock()
        .unwrap()
        .iter()
        .filter(|(t, ok)| !ok && *t >= last_good)
        .count();
    assert!(failures >= 3, "{failures} retries");
    wait_until(Duration::from_secs(5), || member.held(WORKERS).is_empty()).await;
    // Once the store answers again the member takes its partitions back at new epochs.
    store.fail_renew.store(false, Ordering::SeqCst);
    wait_until(Duration::from_secs(30), || member.held(WORKERS).len() == 16).await;
    assert!(member.guards(WORKERS).iter().all(|g| g.epoch() > old_epoch));
    assert!(guards.iter().all(|g| !g.is_valid()));
}

#[tokio::test(start_paused = true)]
async fn two_members_split_sixteen_partitions_eight_eight() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, partitions(), true);
    let b = Member::spawn(store.clone(), 1, partitions(), true);
    wait_until(Duration::from_secs(30), || {
        a.held(WORKERS).len() == 8 && b.held(WORKERS).len() == 8
    })
    .await;
    assert!(disjoint_cover(&[a.held(WORKERS), b.held(WORKERS)], 16));
    // Stable: nothing moves afterwards.
    let before = (a.held(WORKERS), b.held(WORKERS));
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!((a.held(WORKERS), b.held(WORKERS)), before);
}

#[tokio::test(start_paused = true)]
async fn third_member_joins_and_gets_quota_after_revokes() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, partitions(), true);
    let b = Member::spawn(store.clone(), 1, partitions(), true);
    wait_until(Duration::from_secs(30), || {
        a.held(WORKERS).len() == 8 && b.held(WORKERS).len() == 8
    })
    .await;
    let c = Member::spawn(store.clone(), 2, partitions(), true);
    let waited = wait_until(Duration::from_secs(30), || {
        let mut counts = [
            a.held(WORKERS).len(),
            b.held(WORKERS).len(),
            c.held(WORKERS).len(),
        ];
        counts.sort_unstable();
        counts == [5, 5, 6]
    })
    .await;
    // Revokes and releases, not lease expiry.
    assert!(waited < TTL, "{waited:?}");
    assert!(disjoint_cover(
        &[a.held(WORKERS), b.held(WORKERS), c.held(WORKERS)],
        16
    ));
}

#[tokio::test(start_paused = true)]
async fn member_leaves_and_its_partitions_are_taken_after_release_not_after_ttl() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, partitions(), true);
    let b = Member::spawn(store.clone(), 1, partitions(), true);
    wait_until(Duration::from_secs(30), || {
        a.held(WORKERS).len() == 8 && b.held(WORKERS).len() == 8
    })
    .await;
    b.stop.cancel();
    let waited = wait_until(Duration::from_secs(30), || a.held(WORKERS).len() == 16).await;
    assert!(waited < Duration::from_secs(1), "{waited:?}");
    tokio::time::timeout(SHUTDOWN, b.join)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn crashed_member_partitions_are_taken_after_ttl() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, partitions(), true);
    let b = Member::spawn(store.clone(), 1, partitions(), true);
    wait_until(Duration::from_secs(30), || {
        a.held(WORKERS).len() == 8 && b.held(WORKERS).len() == 8
    })
    .await;
    let orphaned = b.guards(WORKERS);
    b.crash();
    let waited = wait_until(Duration::from_secs(30), || a.held(WORKERS).len() == 16).await;
    // B's last renewal was at most one interval before the crash.
    assert!(waited >= TTL - RENEW, "{waited:?}");
    assert!(waited <= TTL + RENEW + SLACK, "{waited:?}");
    // B's guards fenced themselves before A took over.
    assert!(orphaned.iter().all(|g| !g.is_valid()));
}

#[tokio::test(start_paused = true)]
async fn revoke_waits_for_release_before_reassigning() {
    let store = store();
    // A never releases on its own.
    let a = Member::spawn(store.clone(), 0, partitions(), false);
    wait_until(Duration::from_secs(10), || a.held(WORKERS).len() == 16).await;
    let b = Member::spawn(store.clone(), 1, partitions(), true);
    wait_until(Duration::from_secs(10), || {
        a.guards(WORKERS)
            .iter()
            .filter(|g| g.revoke_requested())
            .count()
            == 8
    })
    .await;
    // Well past the ttl: A keeps renewing, so nothing moves while A has not released.
    tokio::time::sleep(TTL * 3).await;
    assert!(b.held(WORKERS).is_empty());
    let revoked: Vec<LeaseGuard> = a
        .guards(WORKERS)
        .into_iter()
        .filter(LeaseGuard::revoke_requested)
        .collect();
    assert_eq!(revoked.len(), 8);
    assert!(revoked.iter().all(LeaseGuard::is_valid));
    // One release moves one partition, promptly.
    a.handle.release(revoked[0].name(), revoked[0].epoch());
    let waited = wait_until(Duration::from_secs(10), || b.held(WORKERS).len() == 1).await;
    assert!(waited < Duration::from_secs(1), "{waited:?}");
    assert!(!revoked[0].is_valid());
    for g in &revoked[1..] {
        a.handle.release(g.name(), g.epoch());
    }
    wait_until(Duration::from_secs(10), || b.held(WORKERS).len() == 8).await;
    assert!(disjoint_cover(&[a.held(WORKERS), b.held(WORKERS)], 16));
}

#[tokio::test(start_paused = true)]
async fn stop_releases_everything_then_leaves() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, partitions(), true);
    wait_until(Duration::from_secs(10), || a.held(WORKERS).len() == 16).await;
    let guards = a.guards(WORKERS);
    a.stop.cancel();
    tokio::time::timeout(Duration::from_secs(1), a.join)
        .await
        .unwrap()
        .unwrap();
    assert!(guards.iter().all(LeaseGuard::revoke_requested));
    assert!(guards.iter().all(|g| !g.is_valid()));
    let view = store.list().await.unwrap();
    assert!(view.members.is_empty());
    assert_eq!(view.leases.len(), 16);
    assert!(view.leases.iter().all(|l| l.holder.is_none()));

    // A member whose items never release (tasks adopted them, then got stuck) leaves after the
    // shutdown timeout anyway.
    let b = Member::spawn(store.clone(), 1, partitions(), false);
    wait_until(Duration::from_secs(10), || b.held(WORKERS).len() == 16).await;
    let guards = b.guards(WORKERS);
    assert!(guards.iter().all(LeaseGuard::adopt));
    let start = Instant::now();
    b.stop.cancel();
    tokio::time::timeout(SHUTDOWN + Duration::from_secs(1), b.join)
        .await
        .unwrap()
        .unwrap();
    assert!(start.elapsed() >= SHUTDOWN);
    assert!(guards.iter().all(|g| !g.is_valid()));
    let view = store.list().await.unwrap();
    assert!(view.members.is_empty());
    assert!(view.leases.iter().all(|l| l.holder.is_none()));
}

#[tokio::test(start_paused = true)]
async fn relinquished_item_is_released_and_backed_off() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, partitions(), false);
    wait_until(Duration::from_secs(10), || a.held(WORKERS).len() == 16).await;
    let lease_of = |guards: Vec<LeaseGuard>| {
        guards
            .into_iter()
            .find(|g| *g.name() == partition(3))
            .unwrap()
    };
    let holder_of_3 = async || {
        let view = store.list().await.unwrap();
        view.leases
            .into_iter()
            .find(|l| l.name == partition(3).as_key())
            .unwrap()
            .holder
    };

    // Held for more than one interval: first backoff is 5 s.
    tokio::time::sleep(RENEW * 2).await;
    let g = lease_of(a.guards(WORKERS));
    a.handle.relinquish(g.name(), g.epoch(), "fenced");
    wait_until(Duration::from_secs(1), || !a.held(WORKERS).contains("3")).await;
    assert!(!g.is_valid());
    assert_eq!(holder_of_3().await, None, "released while still valid");
    assert_eq!(a.handle.status().relinquished, 1);
    let waited = wait_until(Duration::from_secs(20), || a.held(WORKERS).contains("3")).await;
    assert!(waited >= Duration::from_secs(5), "{waited:?}");
    assert!(
        waited <= Duration::from_secs(5) + RENEW + SLACK,
        "{waited:?}"
    );

    // Relinquished again at once: the backoff doubles to 10 s.
    let g = lease_of(a.guards(WORKERS));
    a.handle.relinquish(g.name(), g.epoch(), "fenced");
    wait_until(Duration::from_secs(1), || !a.held(WORKERS).contains("3")).await;
    let waited = wait_until(Duration::from_secs(30), || a.held(WORKERS).contains("3")).await;
    assert!(waited >= Duration::from_secs(10), "{waited:?}");
    assert!(
        waited <= Duration::from_secs(10) + RENEW + SLACK,
        "{waited:?}"
    );

    // A relinquish of an epoch no longer held keeps the current hold.
    a.handle.relinquish(g.name(), g.epoch(), "late");
    tokio::time::sleep(RENEW).await;
    assert!(a.held(WORKERS).contains("3"));

    // Held for an interval or more: the backoff resets to 5 s.
    tokio::time::sleep(RENEW * 2).await;
    let g = lease_of(a.guards(WORKERS));
    a.handle.relinquish(g.name(), g.epoch(), "fenced");
    wait_until(Duration::from_secs(1), || !a.held(WORKERS).contains("3")).await;
    let waited = wait_until(Duration::from_secs(30), || a.held(WORKERS).contains("3")).await;
    assert!(waited >= Duration::from_secs(5), "{waited:?}");
    assert!(
        waited <= Duration::from_secs(5) + RENEW + SLACK,
        "{waited:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn readers_scope_never_revokes_a_live_leader() {
    let store = store();
    let sources = ["a", "b", "c"];
    let a = Member::spawn(store.clone(), 0, readers(&sources), true);
    wait_until(Duration::from_secs(10), || a.held("readers").len() == 3).await;
    let b = Member::spawn(store.clone(), 1, readers(&sources), true);
    let c = Member::spawn(store.clone(), 2, readers(&sources), true);
    // The standbys join; the leader keeps every source, nothing is asked back.
    tokio::time::sleep(TTL * 3).await;
    assert_eq!(a.held("readers").len(), 3);
    assert!(a.guards("readers").iter().all(|g| !g.revoke_requested()));
    assert!(b.held("readers").is_empty() && c.held("readers").is_empty());
    let view = a.handle.view();
    assert_eq!(
        view.members.iter().filter(|m| m.scope == "readers").count(),
        3
    );
    // The leader stops: the standbys take over every source promptly.
    a.stop.cancel();
    let waited = wait_until(Duration::from_secs(10), || {
        disjoint_cover(&[b.held("readers"), c.held("readers")], 3)
    })
    .await;
    assert!(waited < Duration::from_secs(1), "{waited:?}");
    tokio::time::timeout(SHUTDOWN, a.join)
        .await
        .unwrap()
        .unwrap();
    // And then they stay put.
    let before = (b.held("readers"), c.held("readers"));
    tokio::time::sleep(TTL * 3).await;
    assert_eq!((b.held("readers"), c.held("readers")), before);
}

#[tokio::test(start_paused = true)]
async fn expired_guards_are_dropped_from_renewals_not_resurrected() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, partitions(), true);
    let b = Member::spawn(store.clone(), 1, partitions(), true);
    wait_until(Duration::from_secs(30), || {
        a.held(WORKERS).len() == 8 && b.held(WORKERS).len() == 8
    })
    .await;
    let (a_guards, b_guards) = (a.guards(WORKERS), b.guards(WORKERS));
    // Only A's clock jumps past its deadlines (a stall): A's guards expire, B's do not.
    a.clock.advance(TTL);
    assert!(a_guards.iter().all(|g| !g.is_valid()));
    assert!(b_guards.iter().all(LeaseGuard::is_valid));
    wait_until(Duration::from_secs(5), || a.held(WORKERS).is_empty()).await;
    // A's leases are not renewed any more; once they expire in the store A takes its quota
    // again at new epochs, and B never moved.
    wait_until(Duration::from_secs(30), || a.held(WORKERS).len() == 8).await;
    let old: BTreeSet<u64> = a_guards.iter().map(LeaseGuard::epoch).collect();
    assert!(a.guards(WORKERS).iter().all(|g| !old.contains(&g.epoch())));
    assert!(a_guards.iter().all(|g| !g.is_valid()));
    let b_now: Vec<(LeaseName, u64)> = b
        .guards(WORKERS)
        .iter()
        .map(|g| (g.name().clone(), g.epoch()))
        .collect();
    let b_before: Vec<(LeaseName, u64)> = b_guards
        .iter()
        .map(|g| (g.name().clone(), g.epoch()))
        .collect();
    assert_eq!(b_now, b_before);
}

/// Holds 16 partitions, then fails renewals until the guards fence themselves and lets renewals
/// succeed again. Returns the lost guards and when they were lost.
async fn lose_everything(store: &FaultyStore, member: &Member) -> (Vec<LeaseGuard>, Instant) {
    wait_until(Duration::from_secs(10), || member.held(WORKERS).len() == 16).await;
    let guards = member.guards(WORKERS);
    store.fail_renew.store(true, Ordering::SeqCst);
    guards[0].lost().await;
    let lost_at = Instant::now();
    store.fail_renew.store(false, Ordering::SeqCst);
    assert!(guards.iter().all(|g| !g.is_valid()));
    // The coordinator drops them at its next round.
    wait_until(RENEW + SLACK, || member.held(WORKERS).is_empty()).await;
    (guards, lost_at)
}

fn guard_of(guards: &[LeaseGuard], p: u32) -> LeaseGuard {
    guards
        .iter()
        .find(|g| *g.name() == partition(p))
        .unwrap()
        .clone()
}

#[tokio::test(start_paused = true)]
async fn lost_item_is_not_reacquired_until_its_task_acknowledges() {
    let store = Arc::new(FaultyStore::new(store()));
    let member = Member::spawn(store.clone(), 0, partitions(), false);
    let (lost, lost_at) = lose_everything(&store, &member).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // Partition 4's task acknowledges with a release, partition 3's with a relinquish.
    let (g3, g4) = (guard_of(&lost, 3), guard_of(&lost, 4));
    member.handle.release(g4.name(), g4.epoch());
    member.handle.relinquish(g3.name(), g3.epoch(), "lost");
    // 4 comes back as soon as its store row expired (2 s after the guard), no backoff.
    wait_until(Duration::from_secs(10), || {
        member.held(WORKERS).contains("4")
    })
    .await;
    assert!(lost_at.elapsed() <= Duration::from_secs(2) + RENEW + SLACK);
    // 3 comes back after the relinquish backoff (5 s from the acknowledgement).
    wait_until(Duration::from_secs(10), || {
        member.held(WORKERS).contains("3")
    })
    .await;
    assert!(
        lost_at.elapsed() >= Duration::from_secs(6),
        "{:?}",
        lost_at.elapsed()
    );
    // The others were never acknowledged: not taken again before the bound (lease_ttl after the
    // drop, which is no earlier than the loss).
    tokio::time::sleep_until(lost_at + TTL - Duration::from_millis(50)).await;
    assert_eq!(
        member.held(WORKERS),
        BTreeSet::from(["3".to_string(), "4".to_string()])
    );
    // After the bound they come back without any acknowledgement.
    wait_until(Duration::from_secs(10), || member.held(WORKERS).len() == 16).await;
    assert!(
        lost_at.elapsed() <= TTL + RENEW * 2 + SLACK,
        "{:?}",
        lost_at.elapsed()
    );
    let old: BTreeSet<u64> = lost.iter().map(LeaseGuard::epoch).collect();
    assert!(
        member
            .guards(WORKERS)
            .iter()
            .all(|g| !old.contains(&g.epoch()))
    );
}

#[tokio::test(start_paused = true)]
async fn relinquish_of_lost_epoch_applies_backoff() {
    let store = Arc::new(FaultyStore::new(store()));
    let member = Member::spawn(store.clone(), 0, partitions(), false);
    let (lost, _) = lose_everything(&store, &member).await;
    // Nobody acknowledges: after the bound everything is held again at new epochs.
    wait_until(Duration::from_secs(30), || member.held(WORKERS).len() == 16).await;
    let g3 = guard_of(&lost, 3);
    let current = guard_of(&member.guards(WORKERS), 3);
    assert_ne!(current.epoch(), g3.epoch());
    // The task of the lost epoch relinquishes late: the current hold stays...
    member.handle.relinquish(g3.name(), g3.epoch(), "lost");
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(member.handle.status().relinquished, 1);
    assert!(current.is_valid());
    assert_eq!(
        guard_of(&member.guards(WORKERS), 3).epoch(),
        current.epoch()
    );
    // ...but the backoff applies: once released, 3 is not taken again for 5 s.
    member.handle.release(current.name(), current.epoch());
    wait_until(Duration::from_secs(1), || {
        !member.held(WORKERS).contains("3")
    })
    .await;
    let waited = wait_until(Duration::from_secs(20), || {
        member.held(WORKERS).contains("3")
    })
    .await;
    assert!(waited >= Duration::from_millis(4_900), "{waited:?}");
    assert!(
        waited <= Duration::from_secs(5) + RENEW + SLACK,
        "{waited:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn late_renewal_does_not_resurrect_an_expired_guard() {
    let store = Arc::new(FaultyStore::new(store()));
    let member = Member::spawn(store.clone(), 0, readers(&["main"]), false);
    wait_until(Duration::from_secs(10), || {
        !member.held("readers").is_empty()
    })
    .await;
    let guard = member.guards("readers").remove(0);
    let deadline = Instant::now() + guard.remaining();
    // The next renewal is sent before the deadline but answered after it (yet before the
    // deadline it would grant).
    *store.renew_delay.lock().unwrap() = Duration::from_secs(7);
    let started = store.renew_sent.lock().unwrap().len();
    wait_until(Duration::from_secs(20), || {
        let sent = store.renew_sent.lock().unwrap();
        sent.len() > started && Instant::now() > sent[started].0 + Duration::from_secs(7)
    })
    .await;
    let (sent, ok) = store.renew_sent.lock().unwrap()[started];
    assert!(ok && sent < deadline && sent + Duration::from_secs(7) > deadline);
    assert!(sent + TTL - MARGIN > Instant::now());
    assert!(!guard.is_valid(), "a late renewal resurrected the guard");
    assert!(member.held("readers").is_empty());
}

#[tokio::test(start_paused = true)]
async fn grant_arriving_after_its_deadline_is_released_not_published() {
    let store = Arc::new(FaultyStore::new(store()));
    *store.acquire_delay.lock().unwrap() = Duration::from_secs(9);
    let member = Member::spawn(store.clone(), 0, readers(&["main"]), false);
    let published = member.handle.subscribe("readers");
    tokio::time::sleep(Duration::from_millis(9_500)).await;
    assert!(!store.acquire_sent.lock().unwrap().is_empty());
    assert!(
        !published.has_changed().unwrap(),
        "a late grant was published"
    );
    assert!(member.held("readers").is_empty());
    let view = store.list().await.unwrap();
    let row = view
        .leases
        .iter()
        .find(|l| l.name == "reader:main")
        .unwrap();
    assert_eq!(row.holder, None, "a late grant was kept");
    // A timely grant is published.
    *store.acquire_delay.lock().unwrap() = Duration::ZERO;
    wait_until(Duration::from_secs(30), || {
        !member.held("readers").is_empty()
    })
    .await;
    assert!(published.has_changed().unwrap());
    assert!(member.guards("readers")[0].is_valid());
}

#[tokio::test(start_paused = true)]
async fn single_source_reader_fails_over_to_exactly_one_standby() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, readers(&["main"]), true);
    wait_until(Duration::from_secs(10), || a.held("readers").len() == 1).await;
    let b = Member::spawn(store.clone(), 1, readers(&["main"]), true);
    let c = Member::spawn(store.clone(), 2, readers(&["main"]), true);
    tokio::time::sleep(TTL * 3).await;
    assert_eq!(a.held("readers").len(), 1);
    assert!(b.held("readers").is_empty() && c.held("readers").is_empty());
    a.stop.cancel();
    let waited = wait_until(Duration::from_secs(10), || {
        b.held("readers").len() + c.held("readers").len() == 1
    })
    .await;
    assert!(waited < Duration::from_secs(1), "{waited:?}");
    let leader_is_b = !b.held("readers").is_empty();
    tokio::time::sleep(TTL * 3).await;
    assert_eq!(b.held("readers").len() + c.held("readers").len(), 1);
    assert_eq!(!b.held("readers").is_empty(), leader_is_b);
    tokio::time::timeout(SHUTDOWN, a.join)
        .await
        .unwrap()
        .unwrap();
}

/// Collects what the coordinator reports to its observer.
#[derive(Default)]
struct Recorded {
    events: Mutex<Vec<(String, LeaseEvent, LeaseName, u64)>>,
    renews: Mutex<Vec<bool>>,
    rebalances: Mutex<Vec<(String, String, Duration)>>,
}

impl Recorded {
    fn count(&self, event: LeaseEvent) -> usize {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(scope, e, ..)| scope == WORKERS && *e == event)
            .count()
    }
}

impl CoordinatorObserver for Recorded {
    fn lease_event(&self, scope: &str, event: LeaseEvent, name: &LeaseName, epoch: u64) {
        self.events
            .lock()
            .unwrap()
            .push((scope.to_owned(), event, name.clone(), epoch));
    }

    fn renew(&self, _elapsed: Duration, ok: bool) {
        self.renews.lock().unwrap().push(ok);
    }

    fn rebalanced(&self, scope: &str, pipeline: &str, elapsed: Duration) {
        self.rebalances
            .lock()
            .unwrap()
            .push((scope.to_owned(), pipeline.to_owned(), elapsed));
    }
}

/// A member on tokio's clock that reports to `observer`, with an item task that releases at once.
fn observed_member(
    store: Arc<dyn LeaseStore>,
    n: u128,
    observer: Arc<Recorded>,
) -> (CoordinatorHandle, JoinHandle<()>, JoinHandle<()>) {
    let (handle, join) = Coordinator::spawn_observed(
        store,
        mid(n),
        settings(),
        vec![partitions()],
        CancellationToken::new(),
        Arc::new(TokioClock),
        observer,
    )
    .unwrap();
    let worker = auto_release_worker(handle.clone(), WORKERS);
    (handle, join, worker)
}

#[tokio::test(start_paused = true)]
async fn observer_sees_acquires_releases_and_rebalance_timing() {
    let store = store();
    let seen_a = Arc::new(Recorded::default());
    let (a, ..) = observed_member(store.clone(), 0, seen_a.clone());
    wait_until(Duration::from_secs(30), || {
        a.subscribe(WORKERS).borrow().len() == 16
    })
    .await;
    assert_eq!(seen_a.count(LeaseEvent::Acquired), 16);
    assert_eq!(seen_a.count(LeaseEvent::Released), 0);
    assert!(seen_a.renews.lock().unwrap().iter().all(|ok| *ok));
    assert!(!seen_a.renews.lock().unwrap().is_empty());
    // Taking everything from nothing is one rebalance, reported once it holds its full target.
    let first = seen_a.rebalances.lock().unwrap().clone();
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(&first[0].0, WORKERS);
    assert_eq!(&first[0].1, "p");

    let seen_b = Arc::new(Recorded::default());
    let (b, ..) = observed_member(store.clone(), 1, seen_b.clone());
    wait_until(Duration::from_secs(30), || {
        a.subscribe(WORKERS).borrow().len() == 8 && b.subscribe(WORKERS).borrow().len() == 8
    })
    .await;
    // A handed 8 back (released, not lost); B acquired exactly those, none after an expiry.
    assert_eq!(seen_a.count(LeaseEvent::Released), 8);
    assert_eq!(seen_a.count(LeaseEvent::Lost), 0);
    assert_eq!(seen_b.count(LeaseEvent::Acquired), 8);
    assert_eq!(seen_b.count(LeaseEvent::ExpiredTaken), 0);
    // Both timed the move, from the target change to the full target (the paused clock does not
    // advance while the members react to each other, so the durations themselves are not checked).
    let a_moves = seen_a.rebalances.lock().unwrap().clone();
    let b_moves = seen_b.rebalances.lock().unwrap().clone();
    assert_eq!(a_moves.len(), 2, "{a_moves:?}");
    assert_eq!(b_moves.len(), 1, "{b_moves:?}");
}

#[tokio::test(start_paused = true)]
async fn observer_sees_expired_takeover_and_lost_leases() {
    let store = store();
    let seen_a = Arc::new(Recorded::default());
    let (a, ..) = observed_member(store.clone(), 0, seen_a.clone());
    wait_until(Duration::from_secs(30), || {
        a.subscribe(WORKERS).borrow().len() == 16
    })
    .await;
    // B takes half, then crashes without releasing; A takes them after the expiry.
    let seen_b = Arc::new(Recorded::default());
    let (b, join, worker) = observed_member(store.clone(), 1, seen_b.clone());
    wait_until(Duration::from_secs(30), || {
        b.subscribe(WORKERS).borrow().len() == 8
    })
    .await;
    join.abort();
    worker.abort();
    wait_until(Duration::from_secs(60), || {
        a.subscribe(WORKERS).borrow().len() == 16
    })
    .await;
    assert_eq!(seen_a.count(LeaseEvent::ExpiredTaken), 8);
}

/// One-partition (or `n`-partition) scope of pipeline `p`.
fn first_partitions(n: u32) -> ScopeSpec {
    ScopeSpec {
        items: (0..n).map(|p| p.to_string()).collect(),
        ..partitions()
    }
}

/// A member whose grant lands just after its stop (it was acquiring a lease another member had
/// just freed when its own stop came): the grant is handed back at once, not renewed until the
/// shutdown timeout, and nothing else is acquired once the stop was seen.
#[tokio::test(start_paused = true)]
async fn grant_landing_after_stop_is_handed_back_at_once() {
    let gated = Arc::new(GatedLeases::new(store(), Duration::from_millis(10)));
    let member = Member::spawn(gated.clone(), 0, first_partitions(2), false);
    wait_until(Duration::from_secs(10), || gated.acquires() == 1).await;
    let published = member.handle.subscribe(WORKERS);
    let start = Instant::now();
    member.stop.cancel();
    gated.open();
    tokio::time::timeout(SHUTDOWN, member.join)
        .await
        .expect("the member leaves")
        .unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "left after {:?}",
        start.elapsed()
    );
    assert_eq!(gated.acquires(), 1, "an acquire was sent after the stop");
    assert!(published.borrow().is_empty());
    let view = gated.list().await.unwrap();
    assert!(view.members.is_empty());
    assert!(
        view.leases.iter().all(|l| l.holder.is_none()),
        "{:?}",
        view.leases
    );
}

/// Guards published but never adopted by a task (the task stopped with the member before it
/// started them) are handed back at the start of the stop, not held until the shutdown timeout.
#[tokio::test(start_paused = true)]
async fn unadopted_guards_are_handed_back_at_stop() {
    let store = store();
    let member = Member::spawn(store.clone(), 0, partitions(), false);
    wait_until(Duration::from_secs(10), || member.held(WORKERS).len() == 16).await;
    let guards = member.guards(WORKERS);
    let start = Instant::now();
    member.stop.cancel();
    tokio::time::timeout(SHUTDOWN, member.join)
        .await
        .expect("the member leaves")
        .unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "left after {:?}",
        start.elapsed()
    );
    assert!(guards.iter().all(|g| !g.is_valid()));
    let view = store.list().await.unwrap();
    assert!(view.members.is_empty());
    assert!(view.leases.iter().all(|l| l.holder.is_none()));
}

/// Readers configuring different sources: A lists `s1`, B lists `s1` and `s2`. B leads `s1`
/// while another member (Z, listing `s2` only) leads `s2`; when Z stops, B is the only member
/// eligible for `s2` and is at its quota already. It must take `s2` anyway.
#[tokio::test(start_paused = true)]
async fn partial_eligibility_never_strands_a_source() {
    let store = store();
    let z = Member::spawn(store.clone(), 2, readers(&["s2"]), true);
    wait_until(Duration::from_secs(10), || z.held("readers").len() == 1).await;
    let b = Member::spawn(store.clone(), 1, readers(&["s1", "s2"]), true);
    wait_until(Duration::from_secs(10), || b.held("readers").contains("s1")).await;
    let a = Member::spawn(store.clone(), 0, readers(&["s1"]), true);
    tokio::time::sleep(TTL).await;
    assert!(a.held("readers").is_empty(), "the leader of s1 is sticky");
    z.stop.cancel();
    tokio::time::timeout(SHUTDOWN, z.join)
        .await
        .unwrap()
        .unwrap();
    wait_until(Duration::from_secs(10), || b.held("readers").contains("s2")).await;
    assert!(b.held("readers").contains("s1"));
    assert!(a.held("readers").is_empty());
}

/// A stopping member withdraws its memberships at once: the others take the items it already
/// released right away, not when its drain ends (one of its tasks is slow to hand back).
#[tokio::test(start_paused = true)]
async fn stopping_member_withdraws_so_released_items_move_before_the_drain_ends() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, partitions(), false);
    let b = Member::spawn(store.clone(), 1, partitions(), true);
    // A's tasks adopt every guard; on a revoke they release at once, except one that takes 4 s.
    let slow = Duration::from_secs(4);
    let tasks = {
        let handle = a.handle.clone();
        let mut rx = handle.subscribe(WORKERS);
        tokio::spawn(async move {
            let mut seen = BTreeSet::new();
            loop {
                let guards: Vec<LeaseGuard> = rx.borrow_and_update().values().cloned().collect();
                for g in guards {
                    if seen.insert((g.name().clone(), g.epoch())) && g.adopt() {
                        let h = handle.clone();
                        tokio::spawn(async move {
                            tokio::select! {
                                () = g.revoked() => {
                                    if *g.name() == partition(0) {
                                        tokio::time::sleep(slow).await;
                                    }
                                    h.release(g.name(), g.epoch());
                                }
                                () = g.lost() => {}
                            }
                        });
                    }
                }
                if rx.changed().await.is_err() {
                    break;
                }
            }
        })
    };
    wait_until(Duration::from_secs(30), || {
        a.held(WORKERS).len() == 8 && b.held(WORKERS).len() == 8
    })
    .await;
    // With these member ids, the slow partition is A's.
    assert!(a.held(WORKERS).contains("0"), "{:?}", a.held(WORKERS));
    let start = Instant::now();
    a.stop.cancel();
    let waited = wait_until(Duration::from_secs(30), || b.held(WORKERS).len() >= 15).await;
    assert!(
        waited < Duration::from_secs(1),
        "B took A's released items after {waited:?} (A's drain lasts {slow:?})"
    );
    assert!(!b.held(WORKERS).contains("0"));
    wait_until(Duration::from_secs(30), || b.held(WORKERS).len() == 16).await;
    assert!(start.elapsed() >= slow);
    tokio::time::timeout(SHUTDOWN, a.join)
        .await
        .unwrap()
        .unwrap();
    tasks.abort();
}

/// A task acknowledging an epoch the coordinator dropped as lost while the system DB still
/// holds it (the guard expires `safety_margin` before the row) releases that row, so the item
/// is not blocked until the row expires.
#[tokio::test(start_paused = true)]
async fn acknowledging_a_lost_epoch_releases_its_row() {
    let store = Arc::new(FaultyStore::new(store()));
    let member = Member::spawn(store.clone(), 0, partitions(), false);
    let (lost, lost_at) = lose_everything(&store, &member).await;
    let row = async |p: u32| {
        store
            .inner
            .list()
            .await
            .unwrap()
            .leases
            .into_iter()
            .find(|l| l.name == partition(p).as_key())
            .unwrap()
    };
    let (g3, g4) = (guard_of(&lost, 3), guard_of(&lost, 4));
    let before = row(3).await;
    assert_eq!((before.holder, before.epoch), (Some(mid(0)), g3.epoch()));
    member.handle.relinquish(g3.name(), g3.epoch(), "lost");
    member.handle.release(g4.name(), g4.epoch());
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(lost_at.elapsed() < MARGIN, "{:?}", lost_at.elapsed());
    // 3 is backed off, so nobody holds it now; 4 is free for anyone (here: taken back at once).
    assert_eq!(row(3).await.holder, None, "{:?}", row(3).await);
    let r4 = row(4).await;
    assert!(r4.holder.is_none() || r4.epoch > g4.epoch(), "{r4:?}");
    wait_until(Duration::from_secs(1), || {
        member.held(WORKERS).contains("4")
    })
    .await;
    assert!(lost_at.elapsed() < MARGIN, "{:?}", lost_at.elapsed());
}

const REPLAYS: &str = "replays";

fn replays(items: &[&str]) -> ScopeSpec {
    ScopeSpec {
        scope: REPLAYS.into(),
        items: items.iter().map(|s| (*s).to_string()).collect(),
        kind: ScopeKind::Replays,
        digest: "d".into(),
    }
}

fn replay(id: &str) -> LeaseName {
    LeaseName::Replay { id: id.into() }
}

/// A replay's lease is taken when its runner asks, by one member, and is renewed like any other
/// until it is handed back; nothing takes it unasked.
#[tokio::test(start_paused = true)]
async fn a_replay_lease_is_taken_on_request_and_renewed() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, replays(&["p"]), false);
    let b = Member::spawn(store.clone(), 1, replays(&["p"]), false);
    tokio::time::sleep(3 * RENEW).await;
    assert!(a.held(REPLAYS).is_empty() && b.held(REPLAYS).is_empty());
    // What each can run is there for the other to see.
    let seen = a.handle.view().members;
    let seen: Vec<_> = seen.iter().map(|m| (m.member, m.items.clone())).collect();
    let items = vec!["p".to_owned()];
    assert_eq!(seen, [(mid(0), items.clone()), (mid(1), items)]);

    let name = replay("rp-1");
    let (one, two) = tokio::join!(a.handle.acquire(&name), b.handle.acquire(&name));
    assert_ne!(one.is_some(), two.is_some(), "one of them gets it");
    let (a, b) = if one.is_some() { (a, b) } else { (b, a) };
    let guard = one.or(two).unwrap().adopt().expect("fresh");
    tokio::time::sleep(3 * TTL).await;
    assert!(guard.is_valid(), "renewed");
    assert!(b.handle.acquire(&name).await.is_none());
    assert!(a.handle.acquire(&name).await.is_none(), "held already");
    a.handle.release(&name, guard.epoch());
    wait_until(RENEW, || a.held(REPLAYS).is_empty()).await;
    assert!(!guard.is_valid());
    let next = b.handle.acquire(&name).await.expect("free");
    let next = next.adopt().expect("fresh");
    assert!(next.epoch() > guard.epoch());
}

/// A relinquished replay is not taken again by the same member for a while; a dead member's is
/// taken once it expired.
#[tokio::test(start_paused = true)]
async fn a_replay_lease_moves_on() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, replays(&["p"]), false);
    let b = Member::spawn(store.clone(), 1, replays(&["p"]), false);
    let name = replay("rp-1");
    let guard = a.handle.acquire(&name).await.expect("free");
    let guard = guard.adopt().expect("fresh");
    a.handle.relinquish(&name, guard.epoch(), "fenced");
    assert!(a.handle.acquire(&name).await.is_none(), "backs off");
    let guard = b.handle.acquire(&name).await.expect("free for the other");
    let guard = guard.adopt().expect("fresh");
    b.crash();
    tokio::time::sleep(TTL / 2).await;
    assert!(a.handle.acquire(&name).await.is_none(), "not expired");
    tokio::time::sleep(TTL).await;
    assert!(!guard.is_valid());
    assert!(a.handle.acquire(&name).await.is_some());
}

/// A stop asks for the lease back and waits for its runner; then nothing is taken any more. What
/// nobody waited for, or no task adopted, is handed back at once.
#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_a_replay() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, replays(&["p"]), false);
    let (running, unwanted, idle) = (replay("rp-1"), replay("rp-2"), replay("rp-3"));
    let guard = a.handle.acquire(&running).await.expect("free");
    let guard = guard.adopt().expect("fresh");
    let _idle = a.handle.acquire(&idle).await.expect("free");
    {
        let acquire = a.handle.acquire(&unwanted);
        tokio::pin!(acquire);
        // Sent, and given up before the answer.
        assert!(futures::poll!(&mut acquire).is_pending());
    }
    wait_until(RENEW, || a.held(REPLAYS).len() == 2).await;
    a.stop.cancel();
    guard.revoked().await;
    let holder = async |name: &LeaseName| {
        let leases = store.list().await.unwrap().leases;
        let row = leases.into_iter().find(|l| l.name == name.as_key());
        row.and_then(|l| l.holder)
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(holder(&running).await, Some(mid(0)));
    assert_eq!(holder(&idle).await, None);
    assert_eq!(holder(&unwanted).await, None);
    assert!(a.handle.acquire(&unwanted).await.is_none());
    assert!(!a.join.is_finished() && guard.is_valid());
    a.handle.release(&running, guard.epoch());
    wait_until(RENEW, || a.join.is_finished()).await;
    assert_eq!(holder(&running).await, None);
}

/// Whoever asked for a replay's lease goes away before it adopts it: with the answer in hand, with
/// the answer sent and not looked at, or before the answer. The lease goes back each time, so
/// another member can take it, instead of being renewed for nobody.
#[tokio::test(start_paused = true)]
async fn a_replay_lease_nobody_adopts_goes_back() {
    let store = store();
    let a = Member::spawn(store.clone(), 0, replays(&["p"]), false);
    let b = Member::spawn(store.clone(), 1, replays(&["p"]), false);
    let name = replay("rp-1");
    for answered in [None, Some(false), Some(true)] {
        match answered {
            Some(true) => drop(a.handle.acquire(&name).await.expect("free")),
            answered => {
                let acquire = a.handle.acquire(&name);
                tokio::pin!(acquire);
                assert!(futures::poll!(&mut acquire).is_pending());
                if answered.is_some() {
                    // The coordinator answers; the future is not polled again.
                    wait_until(RENEW, || a.held(REPLAYS).len() == 1).await;
                }
            }
        }
        wait_until(RENEW, || a.held(REPLAYS).is_empty()).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let lease = b.handle.acquire(&name).await.expect("free for the other");
        let guard = lease.adopt().expect("fresh");
        b.handle.release(&name, guard.epoch());
        wait_until(RENEW, || b.held(REPLAYS).is_empty()).await;
    }
}
