use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::watch;
use walle_core::cluster::{
    ChangeToken, ClusterView, Grant, LeaseError, LeaseName, LeaseStore, MemberId, Membership,
    Renewal,
};

/// A `LeaseStore` whose grants are held back: every `try_acquire` waits until
/// [`open`](Self::open) was called, then `lag` more, before it reaches the inner store. A test
/// opens it right after cancelling a member's stop, so the grant lands just after the stop (the
/// shutdown race of a member taking a lease another member freed while it stops). Every other
/// call passes straight through.
pub struct GatedLeases {
    inner: Arc<dyn LeaseStore>,
    open: watch::Sender<bool>,
    lag: Duration,
    acquires: AtomicUsize,
}

impl GatedLeases {
    /// Holds `inner`'s grants until [`open`](Self::open), then delays each by `lag`.
    pub fn new(inner: Arc<dyn LeaseStore>, lag: Duration) -> Self {
        Self {
            inner,
            open: watch::channel(false).0,
            lag,
            acquires: AtomicUsize::new(0),
        }
    }

    /// Lets the held (and every later) `try_acquire` through, after `lag`.
    pub fn open(&self) {
        self.open.send_replace(true);
    }

    /// How many `try_acquire` calls were sent so far.
    pub fn acquires(&self) -> usize {
        self.acquires.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl LeaseStore for GatedLeases {
    async fn try_acquire(
        &self,
        member: &MemberId,
        name: &LeaseName,
        ttl: Duration,
    ) -> Result<Option<Grant>, LeaseError> {
        self.acquires.fetch_add(1, Ordering::SeqCst);
        let mut open = self.open.subscribe();
        // The sender lives in `self`, so this only fails if `self` is gone.
        let _ = open.wait_for(|open| *open).await;
        tokio::time::sleep(self.lag).await;
        self.inner.try_acquire(member, name, ttl).await
    }

    async fn renew(
        &self,
        member: &MemberId,
        held: &[(LeaseName, u64)],
        memberships: &[Membership],
        ttl: Duration,
    ) -> Result<Renewal, LeaseError> {
        self.inner.renew(member, held, memberships, ttl).await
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
