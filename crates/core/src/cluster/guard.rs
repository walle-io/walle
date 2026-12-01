//! Lease guards: a holder's local view of one lease (D4).
//!
//! A [`LeaseGuard`] is valid until its deadline, `t_send + lease_ttl - safety_margin` of the last
//! renewal that succeeded (`t_send` read on the member's [`GuardClock`] just before the request
//! was sent), or until the coordinator marks it lost. The store's `expires_at` is later than the
//! deadline, so a holder always stops before anybody else may take the lease.
//!
//! **Adoption.** A guard starts *fresh*. The task that will run its item takes it with
//! [`LeaseGuard::adopt`] before it starts; from then on it owes the coordinator exactly one
//! handback for the epoch. The coordinator may instead take a fresh guard back with
//! [`GuardControl::abandon`] (a stop that comes before any task started it): it then releases the
//! lease itself. Both are one compare-and-swap on the same state, so exactly one of them wins: an
//! abandoned guard is never started, and an adopted one is never released behind its task.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::watch;
use tokio::time::Instant;

use super::LeaseName;

/// The monotonic clock guard deadlines are read on, injectable per member so one member's guards
/// can expire while another member in the same runtime keeps running.
#[async_trait]
pub trait GuardClock: Send + Sync + fmt::Debug {
    fn now(&self) -> Instant;
    /// Resolves once [`now`](Self::now) has reached `deadline`.
    async fn sleep_until(&self, deadline: Instant);
}

/// Production clock: tokio's monotonic clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct TokioClock;

#[async_trait]
impl GuardClock for TokioClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    async fn sleep_until(&self, deadline: Instant) {
        tokio::time::sleep_until(deadline).await;
    }
}

/// Test clock: tokio's clock plus an offset that only grows ([`advance`](Self::advance)). For
/// tests only; production uses [`TokioClock`].
#[derive(Debug)]
pub struct ManualClock {
    offset: watch::Sender<Duration>,
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new()
    }
}

impl ManualClock {
    pub fn new() -> Self {
        Self {
            offset: watch::channel(Duration::ZERO).0,
        }
    }

    /// Moves this clock (only) forward by `by`, waking sleepers whose deadline it passes.
    pub fn advance(&self, by: Duration) {
        self.offset.send_modify(|o| *o += by);
    }
}

#[async_trait]
impl GuardClock for ManualClock {
    fn now(&self) -> Instant {
        Instant::now() + *self.offset.borrow()
    }

    async fn sleep_until(&self, deadline: Instant) {
        let mut offset = self.offset.subscribe();
        loop {
            let ahead = *offset.borrow_and_update();
            let now = Instant::now();
            if now + ahead >= deadline {
                return;
            }
            // The sender lives in `self`, so `changed` only resolves on an advance.
            tokio::select! {
                () = tokio::time::sleep_until(deadline - ahead) => {}
                _ = offset.changed() => {}
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct State {
    deadline: Instant,
    revoke: bool,
    lost: bool,
}

/// Adoption states (see the module docs): `FRESH` moves once, to `ADOPTED` or `ABANDONED`.
const FRESH: u8 = 0;
const ADOPTED: u8 = 1;
const ABANDONED: u8 = 2;

/// A holder's handle on one lease, cloneable. See the module docs.
#[derive(Clone)]
pub struct LeaseGuard {
    name: LeaseName,
    epoch: u64,
    clock: Arc<dyn GuardClock>,
    state: watch::Receiver<State>,
    adoption: Arc<AtomicU8>,
}

/// The coordinator's side of a [`LeaseGuard`]. Dropping it leaves the guard valid until its
/// deadline.
#[derive(Debug)]
pub struct GuardControl {
    state: watch::Sender<State>,
    adoption: Arc<AtomicU8>,
}

impl LeaseGuard {
    /// A guard for `name` at `epoch`, valid until `deadline` on `clock`, and its control.
    pub fn issue(
        name: LeaseName,
        epoch: u64,
        deadline: Instant,
        clock: Arc<dyn GuardClock>,
    ) -> (GuardControl, LeaseGuard) {
        let (tx, rx) = watch::channel(State {
            deadline,
            revoke: false,
            lost: false,
        });
        let adoption = Arc::new(AtomicU8::new(FRESH));
        (
            GuardControl {
                state: tx,
                adoption: Arc::clone(&adoption),
            },
            LeaseGuard {
                name,
                epoch,
                clock,
                state: rx,
                adoption,
            },
        )
    }

    /// Takes the guard for the task about to run its item: `true` once, for the first caller,
    /// while the coordinator has not abandoned it. On `false` the task must not start (the
    /// coordinator hands the lease back itself, or another task took it). After `true`, the task
    /// owes exactly one `release` or `relinquish` of this epoch.
    pub fn adopt(&self) -> bool {
        self.adoption
            .compare_exchange(FRESH, ADOPTED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub fn name(&self) -> &LeaseName {
        &self.name
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// `true` while the deadline is ahead and the coordinator has not marked the lease lost. A
    /// revoke request leaves the guard valid (the holder finishes its tick, then releases).
    pub fn is_valid(&self) -> bool {
        let state = *self.state.borrow();
        !state.lost && self.clock.now() < state.deadline
    }

    /// Time left before the deadline; zero once invalid.
    pub fn remaining(&self) -> Duration {
        let state = *self.state.borrow();
        if state.lost {
            return Duration::ZERO;
        }
        state.deadline.saturating_duration_since(self.clock.now())
    }

    /// Resolves once the guard is invalid: at the deadline (which renewals move), or when the
    /// coordinator marks the lease lost. If the coordinator is gone, the last deadline stands.
    pub async fn lost(&self) {
        let mut state = self.state.clone();
        loop {
            let current = *state.borrow_and_update();
            if current.lost || self.clock.now() >= current.deadline {
                return;
            }
            tokio::select! {
                () = self.clock.sleep_until(current.deadline) => {}
                changed = state.changed() => {
                    if changed.is_err() {
                        // No more updates: the deadline seen last is final.
                        self.clock.sleep_until(current.deadline).await;
                        return;
                    }
                }
            }
        }
    }

    /// The coordinator wants the lease back for a rebalance or a stop: finish the tick, then
    /// call `CoordinatorHandle::release`.
    pub fn revoke_requested(&self) -> bool {
        self.state.borrow().revoke
    }

    /// Resolves once [`revoke_requested`](Self::revoke_requested) is `true`; never if the
    /// coordinator went away without asking (then [`lost`](Self::lost) fires at the deadline).
    pub async fn revoked(&self) {
        let mut state = self.state.clone();
        if state.wait_for(|s| s.revoke).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

impl fmt::Debug for LeaseGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LeaseGuard")
            .field("name", &self.name)
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

impl GuardControl {
    /// The current deadline.
    pub fn deadline(&self) -> Instant {
        self.state.borrow().deadline
    }

    /// Moves the deadline to `deadline` (after a renewal that succeeded). Ignored once the guard
    /// is lost: a lost guard never becomes valid again.
    pub fn extend(&self, deadline: Instant) {
        self.state.send_if_modified(|s| {
            if s.lost || s.deadline == deadline {
                return false;
            }
            s.deadline = deadline;
            true
        });
    }

    /// Asks the holder to release at its next boundary.
    pub fn request_revoke(&self) {
        self.state
            .send_if_modified(|s| !std::mem::replace(&mut s.revoke, true));
    }

    /// Takes back a guard no task has adopted: `true` if it was still fresh, and then no task
    /// ever starts it, so the caller must hand the lease back itself. `false` once adopted.
    pub fn abandon(&self) -> bool {
        self.adoption
            .compare_exchange(FRESH, ABANDONED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Invalidates the guard now.
    pub fn mark_lost(&self) {
        self.state
            .send_if_modified(|s| !std::mem::replace(&mut s.lost, true));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name() -> LeaseName {
        LeaseName::Partition {
            pipeline: "p".into(),
            partition: 0,
        }
    }

    fn issue(clock: Arc<dyn GuardClock>, ttl: Duration) -> (GuardControl, LeaseGuard) {
        let deadline = clock.now() + ttl;
        LeaseGuard::issue(name(), 7, deadline, clock)
    }

    #[tokio::test(start_paused = true)]
    async fn guard_is_valid_until_its_deadline() {
        let (_control, guard) = issue(Arc::new(TokioClock), Duration::from_secs(8));
        assert_eq!(guard.epoch(), 7);
        assert!(guard.is_valid());
        assert_eq!(guard.remaining(), Duration::from_secs(8));
        tokio::time::sleep(Duration::from_millis(7_999)).await;
        assert!(guard.is_valid());
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(!guard.is_valid());
        assert_eq!(guard.remaining(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn lost_resolves_at_the_deadline_and_follows_extensions() {
        let clock: Arc<dyn GuardClock> = Arc::new(TokioClock);
        let start = clock.now();
        let (control, guard) = issue(clock.clone(), Duration::from_secs(8));
        let waiter = tokio::spawn({
            let guard = guard.clone();
            async move { guard.lost().await }
        });
        tokio::time::sleep(Duration::from_secs(5)).await;
        control.extend(start + Duration::from_secs(13));
        waiter.await.unwrap();
        assert_eq!(clock.now() - start, Duration::from_secs(13));
        assert!(!guard.is_valid());
    }

    #[tokio::test(start_paused = true)]
    async fn mark_lost_invalidates_at_once() {
        let (control, guard) = issue(Arc::new(TokioClock), Duration::from_secs(8));
        control.mark_lost();
        assert!(!guard.is_valid());
        assert_eq!(guard.remaining(), Duration::ZERO);
        guard.lost().await;
        // An extension does not resurrect a lost guard.
        control.extend(Instant::now() + Duration::from_secs(60));
        assert!(!guard.is_valid());
    }

    #[tokio::test(start_paused = true)]
    async fn revoke_request_keeps_the_guard_valid() {
        let (control, guard) = issue(Arc::new(TokioClock), Duration::from_secs(8));
        assert!(!guard.revoke_requested());
        let waiter = tokio::spawn({
            let guard = guard.clone();
            async move { guard.revoked().await }
        });
        control.request_revoke();
        waiter.await.unwrap();
        assert!(guard.revoke_requested());
        assert!(guard.is_valid());
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_control_keeps_the_last_deadline() {
        let clock: Arc<dyn GuardClock> = Arc::new(TokioClock);
        let start = clock.now();
        let (control, guard) = issue(clock.clone(), Duration::from_secs(8));
        drop(control);
        assert!(guard.is_valid());
        guard.lost().await;
        assert_eq!(clock.now() - start, Duration::from_secs(8));
    }

    #[test]
    fn adopt_and_abandon_are_exclusive() {
        let (control, guard) = issue(Arc::new(TokioClock), Duration::from_secs(8));
        assert!(guard.adopt());
        assert!(!guard.clone().adopt(), "adopted once only");
        assert!(!control.abandon(), "an adopted guard is not abandoned");

        let (control, guard) = issue(Arc::new(TokioClock), Duration::from_secs(8));
        assert!(control.abandon());
        assert!(!control.abandon());
        assert!(!guard.adopt(), "an abandoned guard is never adopted");
    }

    #[test]
    fn adopt_races_abandon_with_one_winner() {
        for _ in 0..200 {
            let (control, guard) = issue(Arc::new(TokioClock), Duration::from_secs(8));
            let barrier = Arc::new(std::sync::Barrier::new(3));
            let adopters: Vec<_> = (0..2)
                .map(|_| {
                    let guard = guard.clone();
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        guard.adopt()
                    })
                })
                .collect();
            barrier.wait();
            let abandoned = control.abandon();
            let adopted = adopters
                .into_iter()
                .map(|t| t.join().unwrap())
                .filter(|won| *won)
                .count();
            assert_eq!(usize::from(abandoned) + adopted, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn manual_clock_expires_one_members_guards_only() {
        let fast = Arc::new(ManualClock::new());
        let (_c1, skewed) = issue(fast.clone(), Duration::from_secs(8));
        let (_c2, steady) = issue(Arc::new(ManualClock::new()), Duration::from_secs(8));
        let waiter = tokio::spawn({
            let skewed = skewed.clone();
            async move { skewed.lost().await }
        });
        tokio::task::yield_now().await;
        fast.advance(Duration::from_secs(9));
        waiter.await.unwrap();
        assert!(!skewed.is_valid());
        assert!(steady.is_valid());
    }
}
