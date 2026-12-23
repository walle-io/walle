//! The coordinator: one per process in distributed mode (D4, D5, D6).
//!
//! It renews the process's leases and memberships in one round trip per `renew_interval` (or
//! sooner, when [`LeaseStore::wait_change`] reports a release, join or leave), computes each
//! scope's target with [`assign`], acquires free or expired leases targeted to it, asks for the
//! ones targeted elsewhere back, and publishes the [`LeaseGuard`]s it holds per scope.
//!
//! The item tasks (partitions, readers) consume the guards: they [`LeaseGuard::adopt`] a guard
//! before starting its item, stop at a boundary and call [`CoordinatorHandle::release`] when a
//! guard is revoked, and call [`CoordinatorHandle::relinquish`] when they stop because the lease
//! was lost.
//!
//! **Stops.** Once the stop is seen, no new lease is acquired, and a grant that returns after it
//! is released at once. The stop first withdraws the memberships ([`LeaseStore::withdraw`]) and
//! renews only the leases from then on, so the other members stop targeting items here and take
//! each one as soon as it is released rather than when the drain ends. It then abandons ([`GuardControl::abandon`]) every guard no task
//! adopted, releasing those leases at once: the tasks stop with the same token and would never
//! start them, so waiting for their handback would only renew a lease nobody runs. The adopted
//! ones are asked back and awaited as before.
//!
//! **Scope policy.** [`ScopeKind::Partitions`] rebalances to quotas: a held item targeted to
//! another member is revoked. [`ScopeKind::Readers`] is sticky: a live holder is never asked to
//! give a source back; only unheld sources are assigned. [`ScopeKind::Replays`] is not balanced:
//! a replay exists only for a while, so its runner asks for its lease when it wants to run it
//! ([`CoordinatorHandle::acquire`]). Everything else (renewal, guard, revoke at a stop, handback)
//! is as for any lease.
//!
//! **Failures.** A renewal error leaves the guards running until their deadline (they fence
//! themselves) and is retried after 100 ms, doubling up to `renew_interval`. A guard whose
//! deadline passed is dropped from the renewals and never extended again, so a late renewal
//! cannot resurrect it.
//!
//! **Lost items wait for their task.** When a guard is dropped as lost (deadline passed, renewal
//! failed or answered late, or the store reports the lease lost), the item is pending a local
//! stop at that epoch: it is not acquired again until its task acknowledges with `relinquish` or
//! `release` of that epoch, or for `lease_ttl` at most (so a dead task cannot strand the item).
//! The acknowledgement also releases the row at that epoch, which the system DB may still hold
//! (a no-op if someone else took it), so the item does not wait for the row's expiry.
//! The old task does not overlap a new local holder of the same item for that long; a task that
//! is still running after `lease_ttl` can. It is self-fenced by then (its guard is invalid) and
//! fenced in the system DB by the epochs, so nothing it writes counts.
//!
//! **Revokes are not withdrawn.** A revoke request stays when the target flips back to this
//! member before the release: a task may already have committed to stopping when it saw
//! [`LeaseGuard::revoked`] resolve, so clearing the flag would not stop the release and would
//! make the signal non-monotonic. The item is released and acquired again (churn only).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::guard::{GuardClock, GuardControl, LeaseGuard, TokioClock};
use super::{
    Candidate, ChangeToken, ClusterView, LeaseError, LeaseName, LeaseRow, LeaseStore, MemberId,
    Membership, Renewal, assign, check_scopes,
};

/// First retry delay after a failed renewal.
const RENEW_RETRY_MIN: Duration = Duration::from_millis(100);
/// First no-reacquire backoff of a relinquished item.
const RELINQUISH_BACKOFF_MIN: Duration = Duration::from_secs(5);
/// Longest no-reacquire backoff of a relinquished item.
const RELINQUISH_BACKOFF_MAX: Duration = Duration::from_secs(60);

/// Lease timings (D4). The bin builds this from `cluster.*`, which validates
/// `renew_interval * 3 <= lease_ttl`, `safety_margin >= lease_ttl / 10` and
/// `lease_ttl - safety_margin >= 2 * renew_interval`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterSettings {
    pub lease_ttl: Duration,
    pub renew_interval: Duration,
    pub safety_margin: Duration,
    /// How long a stop waits for the item tasks to release before leaving anyway.
    pub shutdown_timeout: Duration,
}

impl Default for ClusterSettings {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(10),
            renew_interval: Duration::from_secs(2),
            safety_margin: Duration::from_secs(2),
            shutdown_timeout: Duration::from_secs(25),
        }
    }
}

impl ClusterSettings {
    /// How long a guard stays valid after the send time of the call that granted or renewed it.
    fn guard_span(&self) -> Duration {
        self.lease_ttl.saturating_sub(self.safety_margin)
    }
}

/// What a scope's items are, and how they are balanced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScopeKind {
    /// Items are source names (`reader:<source>` leases); sticky (D6).
    Readers,
    /// Items are the partition numbers of `pipeline` as decimal strings (`partition:<pipeline>:<n>`
    /// leases); rebalanced to quotas (D5).
    Partitions { pipeline: String },
    /// Leases of replays (`replay:<id>`), taken one by one on request. The scope's items are not
    /// leases but what the member can run, for the others to see. At most one such scope.
    Replays,
}

impl ScopeKind {
    /// The lease of `item`; `None` in a scope whose items are no leases, and for a partition item
    /// that is not a number.
    pub fn lease(&self, item: &str) -> Option<LeaseName> {
        match self {
            ScopeKind::Readers => Some(LeaseName::Reader {
                source: item.to_string(),
            }),
            ScopeKind::Partitions { pipeline } => {
                item.parse().ok().map(|partition| LeaseName::Partition {
                    pipeline: pipeline.clone(),
                    partition,
                })
            }
            ScopeKind::Replays => None,
        }
    }
}

/// One scope the member takes part in: `readers` or `workers:<pipeline>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeSpec {
    pub scope: String,
    /// The items this member can take: the sources it has configured, or every partition.
    pub items: Vec<String>,
    pub kind: ScopeKind,
    /// Published in the membership (the config digest the member runs with).
    pub digest: String,
}

/// The coordinator's own health, for logs and metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CoordinatorStatus {
    /// Renewals failed in a row (0 after a success).
    pub renew_failures: u32,
    /// The last store error (renew, acquire, release or leave).
    pub last_error: Option<String>,
    /// Items relinquished since the start.
    pub relinquished: u64,
    /// The lease key and reason of the last relinquish.
    pub last_relinquish: Option<(String, String)>,
}

/// What happened to a lease, as [`CoordinatorObserver::lease_event`] reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseEvent {
    /// Taken while free (never held, or released).
    Acquired,
    /// Handed back by its task after a revoke, a relinquish or a shutdown, while still valid.
    Released,
    /// The guard was dropped as lost: its deadline passed, a renewal failed or answered late,
    /// the store reported it lost, or a drain ran out.
    Lost,
    /// Taken after the previous holder's expiry (a dead or stalled member's lease).
    ExpiredTaken,
}

impl LeaseEvent {
    /// The value of the `event` attribute of `walle.cluster.lease.events`.
    pub fn as_str(self) -> &'static str {
        match self {
            LeaseEvent::Acquired => "acquired",
            LeaseEvent::Released => "released",
            LeaseEvent::Lost => "lost",
            LeaseEvent::ExpiredTaken => "expired_taken",
        }
    }
}

/// Receives the coordinator's lease events and timings: the telemetry hook. It is defined here so
/// the core stays free of telemetry dependencies; the bin implements it over its metrics. Called
/// from the coordinator task, so it must not block.
pub trait CoordinatorObserver: Send + Sync {
    /// `name` changed hands at `epoch` in `scope`.
    fn lease_event(&self, _scope: &str, _event: LeaseEvent, _name: &LeaseName, _epoch: u64) {}
    /// One renewal round trip took `elapsed`; `ok` is whether it succeeded.
    fn renew(&self, _elapsed: Duration, _ok: bool) {}
    /// This member holds its full target in `scope` again: `elapsed` since the first moment its
    /// target and its holdings differed. Reported for partition scopes only, with their pipeline.
    fn rebalanced(&self, _scope: &str, _pipeline: &str, _elapsed: Duration) {}
}

/// The observer that ignores everything.
struct NoObserver;

impl CoordinatorObserver for NoObserver {}

#[derive(Debug)]
enum Command {
    Release {
        name: LeaseName,
        epoch: u64,
    },
    Relinquish {
        name: LeaseName,
        epoch: u64,
        reason: String,
    },
    Acquire {
        name: LeaseName,
        reply: oneshot::Sender<Option<AcquiredLease>>,
    },
}

/// A lease that [`CoordinatorHandle::acquire`] just took. Dropped before it is
/// [adopted](Self::adopt), wherever that happens (also on its way to a caller that went away), it
/// hands the lease back: nobody else would, and the coordinator would renew it for ever.
#[derive(Debug)]
pub struct AcquiredLease {
    guard: LeaseGuard,
    /// `None` once adopted.
    commands: Option<mpsc::UnboundedSender<Command>>,
}

impl AcquiredLease {
    /// Takes the lease for the task about to run its item, as [`LeaseGuard::adopt`]: `None` when
    /// the coordinator stopped meanwhile and took it back. The caller then owes one
    /// [`release`](CoordinatorHandle::release) or [`relinquish`](CoordinatorHandle::relinquish).
    pub fn adopt(mut self) -> Option<LeaseGuard> {
        self.commands = None;
        self.guard.adopt().then(|| self.guard.clone())
    }
}

impl Drop for AcquiredLease {
    fn drop(&mut self) {
        if let Some(commands) = self.commands.take() {
            // An error means that the coordinator is gone, and released everything.
            let _ = commands.send(Command::Release {
                name: self.guard.name().clone(),
                epoch: self.guard.epoch(),
            });
        }
    }
}

type Guards = BTreeMap<String, LeaseGuard>;

/// How a task that ran under a lease (a partition, a reader) hands it back to the coordinator.
/// Every stop makes exactly one call for the guard's epoch: the coordinator does not take the
/// item again until it gets it (or `lease_ttl` passes).
pub trait LeaseHandback: Send + Sync {
    /// The task stopped after a revoke (or a shutdown) with its guard still valid.
    fn release(&self, name: &LeaseName, epoch: u64);
    /// The task stopped because it lost the lease.
    fn relinquish(&self, name: &LeaseName, epoch: u64, reason: &str);
}

impl LeaseHandback for CoordinatorHandle {
    fn release(&self, name: &LeaseName, epoch: u64) {
        CoordinatorHandle::release(self, name, epoch);
    }

    fn relinquish(&self, name: &LeaseName, epoch: u64, reason: &str) {
        CoordinatorHandle::relinquish(self, name, epoch, reason);
    }
}

/// Talks to a running coordinator. Cloneable.
#[derive(Debug, Clone)]
pub struct CoordinatorHandle {
    member: MemberId,
    commands: mpsc::UnboundedSender<Command>,
    scopes: Arc<BTreeMap<String, watch::Receiver<Guards>>>,
    view: watch::Receiver<ClusterView>,
    status: watch::Receiver<CoordinatorStatus>,
}

impl CoordinatorHandle {
    pub fn member(&self) -> MemberId {
        self.member
    }

    /// The items of `scope` this member holds now, with their guards. A scope the coordinator was
    /// not spawned with yields a map that stays empty.
    pub fn subscribe(&self, scope: &str) -> watch::Receiver<Guards> {
        match self.scopes.get(scope) {
            Some(rx) => rx.clone(),
            None => watch::channel(Guards::new()).1,
        }
    }

    /// Take the lease of a replay now ([`ScopeKind::Replays`]), or `None` when another member (or
    /// this one) holds it, when it was relinquished here a moment ago, when the store cannot say,
    /// and once the coordinator stops. The caller [adopts](AcquiredLease::adopt) it before it
    /// starts.
    pub async fn acquire(&self, name: &LeaseName) -> Option<AcquiredLease> {
        let (reply, lease) = oneshot::channel();
        let command = Command::Acquire {
            name: name.clone(),
            reply,
        };
        self.commands.send(command).ok()?;
        lease.await.ok().flatten()
    }

    /// The item's task stopped at a boundary after a revoke: release the lease if still held at
    /// `epoch`. For an item whose guard was lost at `epoch`, this acknowledges the stop (no
    /// backoff) so the item can be acquired again.
    pub fn release(&self, name: &LeaseName, epoch: u64) {
        // A send error means the coordinator stopped; its leave released everything.
        let _ = self.commands.send(Command::Release {
            name: name.clone(),
            epoch,
        });
    }

    /// The item's task stopped because it lost the lease: drop it from the renewals, release it
    /// if the guard is still valid, and do not take the item again for a backoff (5 s, doubling
    /// to 1 min; back to 5 s once a hold lasted one renew interval). Also acknowledges the stop of
    /// an item whose guard was lost at `epoch`. When the item is held at another epoch by now,
    /// that hold stays and only the backoff applies.
    pub fn relinquish(&self, name: &LeaseName, epoch: u64, reason: impl Into<String>) {
        let _ = self.commands.send(Command::Relinquish {
            name: name.clone(),
            epoch,
            reason: reason.into(),
        });
    }

    /// The last renewal's view (empty, with `now` 0, before the first one succeeded).
    pub fn view(&self) -> ClusterView {
        self.view.borrow().clone()
    }

    pub fn status(&self) -> CoordinatorStatus {
        self.status.borrow().clone()
    }
}

/// Spawns the coordinator task.
pub struct Coordinator;

impl Coordinator {
    /// Spawns the coordinator on tokio's clock. It runs until `stop`, then releases the leases no
    /// task adopted, asks for every other lease back, waits up to `shutdown_timeout` for the
    /// releases, and leaves. Leases whose task has
    /// not released by then are marked lost and released by `leave` at that deadline anyway: a
    /// stuck task is stopped by its guard and fenced in the system DB (claim, parking fence,
    /// writer epochs), so it cannot act after the new holder takes over. Fails at once with
    /// [`LeaseError::DuplicateScope`] when two specs share a scope.
    pub fn spawn(
        store: Arc<dyn LeaseStore>,
        member: MemberId,
        settings: ClusterSettings,
        scopes: Vec<ScopeSpec>,
        stop: CancellationToken,
    ) -> Result<(CoordinatorHandle, JoinHandle<()>), LeaseError> {
        Self::spawn_with_clock(store, member, settings, scopes, stop, Arc::new(TokioClock))
    }

    /// [`spawn`](Self::spawn) with guard deadlines on `clock`.
    pub fn spawn_with_clock(
        store: Arc<dyn LeaseStore>,
        member: MemberId,
        settings: ClusterSettings,
        scopes: Vec<ScopeSpec>,
        stop: CancellationToken,
        clock: Arc<dyn GuardClock>,
    ) -> Result<(CoordinatorHandle, JoinHandle<()>), LeaseError> {
        Self::spawn_observed(
            store,
            member,
            settings,
            scopes,
            stop,
            clock,
            Arc::new(NoObserver),
        )
    }

    /// [`spawn_with_clock`](Self::spawn_with_clock) reporting lease events and timings to
    /// `observer`.
    pub fn spawn_observed(
        store: Arc<dyn LeaseStore>,
        member: MemberId,
        settings: ClusterSettings,
        scopes: Vec<ScopeSpec>,
        stop: CancellationToken,
        clock: Arc<dyn GuardClock>,
        observer: Arc<dyn CoordinatorObserver>,
    ) -> Result<(CoordinatorHandle, JoinHandle<()>), LeaseError> {
        let (handle, runner) = Self::build(store, member, settings, scopes, stop, clock, observer)?;
        Ok((handle, tokio::spawn(runner.run())))
    }

    /// The coordinator, not running yet.
    fn build(
        store: Arc<dyn LeaseStore>,
        member: MemberId,
        settings: ClusterSettings,
        scopes: Vec<ScopeSpec>,
        stop: CancellationToken,
        clock: Arc<dyn GuardClock>,
        observer: Arc<dyn CoordinatorObserver>,
    ) -> Result<(CoordinatorHandle, Runner), LeaseError> {
        check_scopes(&memberships(&scopes))?;
        let (commands_tx, commands) = mpsc::unbounded_channel();
        let (view_tx, view) = watch::channel(ClusterView {
            token: store.change_token(),
            members: Vec::new(),
            leases: Vec::new(),
            now: 0,
        });
        let (status_tx, status) = watch::channel(CoordinatorStatus::default());
        let mut receivers = BTreeMap::new();
        let mut states = Vec::new();
        let mut items = BTreeMap::new();
        for (index, spec) in scopes.into_iter().enumerate() {
            let (published, rx) = watch::channel(Guards::new());
            receivers.insert(spec.scope.clone(), rx);
            for item in &spec.items {
                if let Some(name) = spec.kind.lease(item) {
                    items.insert(name, (index, item.clone()));
                }
            }
            states.push(ScopeState {
                spec,
                held: BTreeMap::new(),
                backoff: BTreeMap::new(),
                pending: BTreeMap::new(),
                published,
                unsettled_since: None,
            });
        }
        let handle = CoordinatorHandle {
            member,
            commands: commands_tx.clone(),
            scopes: Arc::new(receivers),
            view,
            status,
        };
        let runner = Runner {
            store,
            member,
            settings,
            clock,
            observer,
            scopes: states,
            items,
            commands,
            commands_tx,
            view: view_tx,
            status: status_tx,
            token: None,
            retry: RENEW_RETRY_MIN,
            stop,
            withdrawn: false,
        };
        Ok((handle, runner))
    }
}

fn memberships(scopes: &[ScopeSpec]) -> Vec<Membership> {
    scopes
        .iter()
        .map(|s| Membership {
            scope: s.scope.clone(),
            items: s.items.clone(),
            digest: s.digest.clone(),
        })
        .collect()
}

/// A lease the member holds.
struct Held {
    name: LeaseName,
    epoch: u64,
    control: GuardControl,
    guard: LeaseGuard,
    /// Guard-clock time of the grant's send.
    since: Instant,
}

/// The no-reacquire backoff of a relinquished item.
struct Backoff {
    until: Instant,
    delay: Duration,
}

/// An item whose guard was dropped as lost, until its task acknowledges or `until` passes.
struct PendingStop {
    epoch: u64,
    until: Instant,
}

struct ScopeState {
    spec: ScopeSpec,
    held: BTreeMap<String, Held>,
    backoff: BTreeMap<String, Backoff>,
    pending: BTreeMap<String, PendingStop>,
    published: watch::Sender<Guards>,
    /// Since when the items held differ from the items targeted here (partition scopes).
    unsettled_since: Option<Instant>,
}

struct Runner {
    store: Arc<dyn LeaseStore>,
    member: MemberId,
    settings: ClusterSettings,
    clock: Arc<dyn GuardClock>,
    observer: Arc<dyn CoordinatorObserver>,
    scopes: Vec<ScopeState>,
    /// Lease name to (scope index, item).
    items: BTreeMap<LeaseName, (usize, String)>,
    commands: mpsc::UnboundedReceiver<Command>,
    /// For the leases handed out ([`AcquiredLease`]). It also keeps `commands` open when every
    /// handle is dropped, so `recv` never spins on `None`.
    commands_tx: mpsc::UnboundedSender<Command>,
    view: watch::Sender<ClusterView>,
    status: watch::Sender<CoordinatorStatus>,
    /// From the last renewal that succeeded.
    token: Option<ChangeToken>,
    /// The next renewal retry delay.
    retry: Duration,
    /// The member's stop: once cancelled, nothing new is acquired.
    stop: CancellationToken,
    /// The stop withdrew the memberships: renewals extend the leases only.
    withdrawn: bool,
}

impl Runner {
    async fn run(mut self) {
        let stop = self.stop.clone();
        while !stop.is_cancelled() {
            let renewed = self.tick(true).await;
            let wait = if renewed {
                self.settings.renew_interval
            } else {
                self.next_retry()
            };
            let token = self.token.filter(|_| renewed);
            let store = self.store.clone();
            tokio::select! {
                () = stop.cancelled() => {}
                Some(command) = self.commands.recv() => self.handle_all(command).await,
                () = wait_change(store.as_ref(), token, wait) => {}
            }
        }
        self.shutdown().await;
    }

    /// Withdraws the memberships, hands back the leases no task adopted, asks for the rest back,
    /// keeps renewing the leases while the item tasks release (up to `shutdown_timeout`), then
    /// leaves.
    async fn shutdown(&mut self) {
        self.withdraw().await;
        self.abandon_unadopted().await;
        for scope in &self.scopes {
            for held in scope.held.values() {
                held.control.request_revoke();
            }
        }
        let deadline = Instant::now() + self.settings.shutdown_timeout;
        while self.scopes.iter().any(|s| !s.held.is_empty()) && Instant::now() < deadline {
            let wait = if self.tick(false).await {
                self.settings.renew_interval
            } else {
                self.next_retry()
            };
            if !self.withdrawn {
                self.withdraw().await;
            }
            self.abandon_unadopted().await;
            if self.scopes.iter().all(|s| s.held.is_empty()) {
                break;
            }
            let until = (Instant::now() + wait).min(deadline);
            tokio::select! {
                Some(command) = self.commands.recv() => self.handle_all(command).await,
                () = tokio::time::sleep_until(until) => {}
            }
        }
        for scope in &mut self.scopes {
            for (_, held) in std::mem::take(&mut scope.held) {
                held.control.mark_lost();
                self.observer.lease_event(
                    &scope.spec.scope,
                    LeaseEvent::Lost,
                    &held.name,
                    held.epoch,
                );
            }
        }
        self.publish();
        if let Err(e) = self.store.leave(&self.member).await {
            self.record_error(&e);
        }
    }

    /// Deletes the memberships at the start of the stop, so the other members stop targeting
    /// items here and take each one as soon as it is released, instead of when the drain ends.
    /// The drain's renewals then send no memberships. On an error the next drain round retries;
    /// the memberships also expire after `lease_ttl` since nothing upserts them any more.
    async fn withdraw(&mut self) {
        match self.store.withdraw(&self.member).await {
            Ok(()) => self.withdrawn = true,
            Err(e) => self.record_error(&e),
        }
    }

    /// Abandons every held guard no task adopted and releases its lease now: no task will ever
    /// run it, so none would hand it back.
    async fn abandon_unadopted(&mut self) {
        let mut abandoned = Vec::new();
        for scope in &mut self.scopes {
            let fresh: Vec<String> = scope
                .held
                .iter()
                .filter(|(_, h)| h.control.abandon())
                .map(|(item, _)| item.clone())
                .collect();
            for item in fresh {
                if let Some(held) = scope.held.remove(&item) {
                    held.control.mark_lost();
                    abandoned.push(held);
                }
            }
        }
        if abandoned.is_empty() {
            return;
        }
        self.publish();
        for held in abandoned {
            if let Err(e) = self
                .store
                .release(&self.member, &held.name, held.epoch)
                .await
            {
                self.record_error(&e);
            }
            self.lease_event(&held.name, LeaseEvent::Released, held.epoch);
        }
    }

    fn next_retry(&mut self) -> Duration {
        let wait = self.retry;
        self.retry = (self.retry * 2).min(self.settings.renew_interval);
        wait
    }

    /// One round: drop expired guards, renew, then (when `balance`) acquire and revoke per scope.
    /// Returns whether the renewal succeeded.
    async fn tick(&mut self, balance: bool) -> bool {
        self.drop_expired();
        let held: Vec<(LeaseName, u64)> = self
            .scopes
            .iter()
            .flat_map(|s| s.held.values().map(|h| (h.name.clone(), h.epoch)))
            .collect();
        // Once the stop began, the memberships are not renewed: the drain only keeps the leases.
        let memberships = if self.stop.is_cancelled() {
            Vec::new()
        } else {
            memberships(
                &self
                    .scopes
                    .iter()
                    .map(|s| s.spec.clone())
                    .collect::<Vec<_>>(),
            )
        };
        let sent = self.clock.now();
        let renewed = self
            .store
            .renew(&self.member, &held, &memberships, self.settings.lease_ttl)
            .await;
        self.observer.renew(
            self.clock.now().saturating_duration_since(sent),
            renewed.is_ok(),
        );
        let renewal = match renewed {
            Ok(renewal) => renewal,
            Err(e) => {
                self.status.send_modify(|s| {
                    s.renew_failures = s.renew_failures.saturating_add(1);
                    s.last_error = Some(e.to_string());
                });
                self.drop_expired();
                self.publish();
                return false;
            }
        };
        self.retry = RENEW_RETRY_MIN;
        self.status.send_if_modified(|s| {
            let changed = s.renew_failures != 0;
            s.renew_failures = 0;
            changed
        });
        self.apply_renewal(&renewal, sent);
        self.token = Some(renewal.token);
        self.view.send_replace(ClusterView {
            token: renewal.token,
            members: renewal.members.clone(),
            leases: renewal.leases.clone(),
            now: renewal.now,
        });
        if balance {
            for index in 0..self.scopes.len() {
                self.balance(index, &renewal).await;
            }
        }
        self.publish();
        true
    }

    /// Marks guards whose deadline passed lost and stops renewing them.
    fn drop_expired(&mut self) {
        self.drop_lost(|h| !h.guard.is_valid());
    }

    /// Removes the held items `lost` selects, marks their guards lost, and keeps each pending a
    /// local stop at its epoch for at most `lease_ttl`.
    fn drop_lost(&mut self, mut lost: impl FnMut(&Held) -> bool) {
        let until = self.clock.now() + self.settings.lease_ttl;
        for scope in &mut self.scopes {
            let gone: Vec<String> = scope
                .held
                .iter()
                .filter(|(_, h)| lost(h))
                .map(|(item, _)| item.clone())
                .collect();
            for item in gone {
                if let Some(h) = scope.held.remove(&item) {
                    h.control.mark_lost();
                    self.observer.lease_event(
                        &scope.spec.scope,
                        LeaseEvent::Lost,
                        &h.name,
                        h.epoch,
                    );
                    scope.pending.insert(
                        item,
                        PendingStop {
                            epoch: h.epoch,
                            until,
                        },
                    );
                }
            }
        }
    }

    /// Extends the renewed guards to `sent + ttl - margin`; marks the rest lost. A guard whose
    /// deadline passed while the renewal was in flight is lost too, not extended.
    fn apply_renewal(&mut self, renewal: &Renewal, sent: Instant) {
        let renewed: BTreeSet<&LeaseName> = renewal.renewed.iter().collect();
        let now = self.clock.now();
        self.drop_lost(|h| !renewed.contains(&h.name) || now >= h.control.deadline());
        let deadline = sent + self.settings.guard_span();
        for scope in &self.scopes {
            for h in scope.held.values() {
                h.control.extend(deadline);
            }
        }
    }

    async fn balance(&mut self, index: usize, renewal: &Renewal) {
        if self.scopes[index].spec.kind == ScopeKind::Replays {
            return;
        }
        let started = self.clock.now();
        let me = self.member;
        let scope = &self.scopes[index];
        let spec = &scope.spec;
        let live: Vec<Candidate> = renewal
            .members
            .iter()
            .filter(|m| m.scope == spec.scope && m.expires_at >= renewal.now)
            .map(|m| Candidate {
                id: m.member,
                eligible: m.items.iter().cloned().collect(),
            })
            .collect();
        let rows: BTreeMap<&str, &LeaseRow> = renewal
            .leases
            .iter()
            .map(|l| (l.name.as_str(), l))
            .collect();
        let row_of = |item: &str| {
            let name = spec.kind.lease(item)?;
            let row = rows.get(name.as_key().as_str()).copied();
            Some((name, row))
        };
        let mut leases = BTreeMap::new();
        for item in &spec.items {
            if let Some(lease) = row_of(item) {
                leases.insert(item.clone(), lease);
            }
        }
        // The holders of every item a live member lists, not only ours: `assign` balances them
        // all, so members listing different items agree on the target.
        let mut holders = BTreeMap::new();
        let listed: BTreeSet<&String> = spec
            .items
            .iter()
            .chain(live.iter().flat_map(|c| c.eligible.iter()))
            .collect();
        for item in listed {
            if let Some(holder) = row_of(item).and_then(|(_, row)| row?.holder) {
                holders.insert(item.clone(), holder);
            }
        }
        let target = assign(&spec.scope, &spec.items, &live, &holders);

        if matches!(spec.kind, ScopeKind::Partitions { .. }) {
            for (item, held) in &scope.held {
                if target.get(item).is_some_and(|m| *m != me) {
                    held.control.request_revoke();
                }
            }
        }

        let now = self.clock.now();
        let wanted: Vec<(String, LeaseName, bool)> = leases
            .into_iter()
            .filter(|(item, (_, row))| {
                target.get(item) == Some(&me)
                    && !scope.held.contains_key(item)
                    && scope.backoff.get(item).is_none_or(|b| now >= b.until)
                    && scope.pending.get(item).is_none_or(|p| now >= p.until)
                    // Only free or expired rows: try_acquire decides, this only saves calls.
                    && row.is_none_or(|r| r.holder.is_none() || r.expires_at < renewal.now)
            })
            .map(|(item, (name, row))| {
                // A row still naming a holder that passed the filter above is an expired one.
                (item, name, row.is_some_and(|r| r.holder.is_some()))
            })
            .collect();
        let wanted_here: BTreeSet<String> = match spec.kind {
            ScopeKind::Partitions { .. } => spec
                .items
                .iter()
                .filter(|item| target.get(*item) == Some(&me))
                .cloned()
                .collect(),
            ScopeKind::Readers | ScopeKind::Replays => BTreeSet::new(),
        };
        // The start of a rebalance: what is held already differs from the target.
        self.track_rebalance(index, &wanted_here, started);
        for (item, name, expired) in wanted {
            if self.stop.is_cancelled() {
                // Stopping: take nothing new (the stop hands everything back anyway).
                break;
            }
            self.take(index, item, name, expired).await;
        }
        self.track_rebalance(index, &wanted_here, started);
    }

    /// Acquires the lease `name` of `item` in scope `index`, if it is free or expired (`expired`:
    /// it is known to name a holder still, which is reported). Returns the guard now held.
    async fn take(
        &mut self,
        index: usize,
        item: String,
        name: LeaseName,
        expired: bool,
    ) -> Option<LeaseGuard> {
        let me = self.member;
        let sent = self.clock.now();
        let acquired = self
            .store
            .try_acquire(&me, &name, self.settings.lease_ttl)
            .await;
        let grant = match acquired {
            Ok(grant) => grant?,
            Err(e) => {
                self.record_error(&e);
                return None;
            }
        };
        let deadline = sent + self.settings.guard_span();
        if self.clock.now() >= deadline || self.stop.is_cancelled() {
            // Granted too late to act on, or after the stop: hand it back instead of publishing
            // it.
            if let Err(e) = self.store.release(&me, &grant.name, grant.epoch).await {
                self.record_error(&e);
            }
            return None;
        }
        let (control, guard) = LeaseGuard::issue(
            grant.name.clone(),
            grant.epoch,
            deadline,
            self.clock.clone(),
        );
        let event = if expired {
            LeaseEvent::ExpiredTaken
        } else {
            LeaseEvent::Acquired
        };
        let scope = &mut self.scopes[index];
        self.observer
            .lease_event(&scope.spec.scope, event, &grant.name, grant.epoch);
        scope.pending.remove(&item);
        scope.held.insert(
            item,
            Held {
                name: grant.name,
                epoch: grant.epoch,
                control,
                guard: guard.clone(),
                since: sent,
            },
        );
        Some(guard)
    }

    /// [`CoordinatorHandle::acquire`]: nothing during a stop, nor what is held, waits for its
    /// task's stop or was relinquished a moment ago.
    async fn acquire_on_demand(&mut self, name: LeaseName) -> Option<LeaseGuard> {
        let LeaseName::Replay { id: item } = &name else {
            return None;
        };
        if self.stop.is_cancelled() {
            return None;
        }
        let index = (self.scopes.iter()).position(|s| s.spec.kind == ScopeKind::Replays)?;
        let scope = &mut self.scopes[index];
        let now = self.clock.now();
        // One that has run out counts for the length of the next one for a while longer.
        scope
            .backoff
            .retain(|_, b| now < b.until + RELINQUISH_BACKOFF_MAX);
        if scope.held.contains_key(item)
            || scope.backoff.get(item).is_some_and(|b| now < b.until)
            || scope.pending.get(item).is_some_and(|p| now < p.until)
        {
            return None;
        }
        let key = name.as_key();
        let expired =
            (self.view.borrow().leases.iter()).any(|row| row.name == key && row.holder.is_some());
        let item = item.clone();
        let guard = self
            .take(index, item.clone(), name.clone(), expired)
            .await?;
        self.items.insert(name, (index, item));
        Some(guard)
    }

    /// Times a partition scope's rebalance: from the first round where the items held differ
    /// from the items targeted here, to the round where they match again.
    fn track_rebalance(&mut self, index: usize, wanted: &BTreeSet<String>, started: Instant) {
        let scope = &mut self.scopes[index];
        let ScopeKind::Partitions { pipeline } = &scope.spec.kind else {
            return;
        };
        let settled = scope.held.keys().eq(wanted.iter());
        match (settled, scope.unsettled_since) {
            (false, None) => scope.unsettled_since = Some(started),
            (true, Some(since)) => {
                scope.unsettled_since = None;
                let elapsed = self.clock.now().saturating_duration_since(since);
                self.observer
                    .rebalanced(&scope.spec.scope, pipeline, elapsed);
            }
            _ => {}
        }
    }

    /// Handles `first` and every command already queued.
    async fn handle_all(&mut self, first: Command) {
        self.handle(first).await;
        while let Ok(command) = self.commands.try_recv() {
            self.handle(command).await;
        }
        self.publish();
    }

    async fn handle(&mut self, command: Command) {
        let replay = match &command {
            Command::Release { name, .. } | Command::Relinquish { name, .. } => {
                matches!(name, LeaseName::Replay { .. }).then(|| name.clone())
            }
            Command::Acquire { .. } => None,
        };
        self.apply(command).await;
        if let Some(name) = replay {
            self.forget_replay(&name);
        }
    }

    /// Drops the entry of a replay this member is done with. Replays are known only from their
    /// acquisition, and there is a new name for each, so the entries would pile up.
    fn forget_replay(&mut self, name: &LeaseName) {
        if let Some((index, item)) = self.items.get(name) {
            let scope = &self.scopes[*index];
            if !scope.held.contains_key(item) && !scope.pending.contains_key(item) {
                self.items.remove(name);
            }
        }
    }

    async fn apply(&mut self, command: Command) {
        match command {
            Command::Release { name, epoch } => {
                let was_pending = self.acknowledge(&name, epoch);
                let Some(held) = self.take_held(&name, epoch) else {
                    if was_pending {
                        self.release_lost(&name, epoch).await;
                    }
                    return;
                };
                held.control.mark_lost();
                if let Err(e) = self.store.release(&self.member, &name, epoch).await {
                    self.record_error(&e);
                }
                self.lease_event(&name, LeaseEvent::Released, epoch);
            }
            Command::Acquire { name, reply } => {
                let guard = self.acquire_on_demand(name).await;
                let lease = guard.map(|guard| AcquiredLease {
                    guard,
                    commands: Some(self.commands_tx.clone()),
                });
                // Nobody waits for it any more: it is dropped here, and so handed back.
                let _ = reply.send(lease);
            }
            Command::Relinquish {
                name,
                epoch,
                reason,
            } => {
                let Some((index, item)) = self.items.get(&name).cloned() else {
                    return;
                };
                let was_pending = self.acknowledge(&name, epoch);
                // Held at another epoch: the current hold stays, the backoff still applies.
                let held_for = match self.take_held(&name, epoch) {
                    Some(held) => {
                        let valid = held.guard.is_valid();
                        held.control.mark_lost();
                        if valid {
                            if let Err(e) = self.store.release(&self.member, &name, epoch).await {
                                self.record_error(&e);
                            }
                            self.lease_event(&name, LeaseEvent::Released, epoch);
                        } else {
                            self.lease_event(&name, LeaseEvent::Lost, epoch);
                        }
                        self.clock.now().saturating_duration_since(held.since)
                    }
                    None => {
                        if was_pending {
                            self.release_lost(&name, epoch).await;
                        }
                        Duration::ZERO
                    }
                };
                let now = self.clock.now();
                let renew_interval = self.settings.renew_interval;
                let backoff = &mut self.scopes[index].backoff;
                let delay = match backoff.get(&item) {
                    Some(b) if held_for < renew_interval => {
                        (b.delay * 2).min(RELINQUISH_BACKOFF_MAX)
                    }
                    _ => RELINQUISH_BACKOFF_MIN,
                };
                backoff.insert(
                    item,
                    Backoff {
                        until: now + delay,
                        delay,
                    },
                );
                self.status.send_modify(|s| {
                    s.relinquished += 1;
                    s.last_relinquish = Some((name.as_key(), reason));
                });
            }
        }
    }

    /// The item's task stopped at `epoch`: lift a pending local stop at that epoch. Returns
    /// whether one was lifted.
    fn acknowledge(&mut self, name: &LeaseName, epoch: u64) -> bool {
        if let Some((index, item)) = self.items.get(name) {
            let pending = &mut self.scopes[*index].pending;
            if pending.get(item).is_some_and(|p| p.epoch == epoch) {
                pending.remove(item);
                return true;
            }
        }
        false
    }

    /// The task of an epoch dropped as lost has stopped. The system DB may still hold the row
    /// at that epoch (the guard expires `safety_margin` before it, and a renewal answered late
    /// or failed client-side may have extended it): release it so the item is free now rather
    /// than at the row's expiry. A no-op when another holder took it since.
    async fn release_lost(&mut self, name: &LeaseName, epoch: u64) {
        if let Err(e) = self.store.release(&self.member, name, epoch).await {
            self.record_error(&e);
        }
    }

    /// Removes and returns the lease if held at `epoch`.
    fn take_held(&mut self, name: &LeaseName, epoch: u64) -> Option<Held> {
        let (index, item) = self.items.get(name)?;
        let held = &mut self.scopes[*index].held;
        if held.get(item).is_some_and(|h| h.epoch == epoch) {
            held.remove(item)
        } else {
            None
        }
    }

    /// Reports `event` of `name` to the observer, with the scope of the item.
    fn lease_event(&self, name: &LeaseName, event: LeaseEvent, epoch: u64) {
        if let Some((index, _)) = self.items.get(name) {
            self.observer
                .lease_event(&self.scopes[*index].spec.scope, event, name, epoch);
        }
    }

    fn record_error(&self, e: &LeaseError) {
        self.status
            .send_modify(|s| s.last_error = Some(e.to_string()));
    }

    /// Publishes each scope's guards when the held items or their epochs changed.
    fn publish(&self) {
        for scope in &self.scopes {
            scope.published.send_if_modified(|current| {
                let same = current.len() == scope.held.len()
                    && current
                        .iter()
                        .zip(&scope.held)
                        .all(|((a, ga), (b, hb))| a == b && ga.epoch() == hb.epoch);
                if !same {
                    *current = scope
                        .held
                        .iter()
                        .map(|(item, h)| (item.clone(), h.guard.clone()))
                        .collect();
                }
                !same
            });
        }
    }
}

/// Waits for a change after `token` for up to `wait`, or just `wait` without a token or when the
/// store errors.
async fn wait_change(store: &dyn LeaseStore, token: Option<ChangeToken>, wait: Duration) {
    let until = Instant::now() + wait;
    if let Some(token) = token
        && store.wait_change(token, wait).await.is_ok()
    {
        return;
    }
    tokio::time::sleep_until(until).await;
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use async_trait::async_trait;
    use uuid::Uuid;

    use super::super::{ChangeSignal, Grant};
    use super::*;

    /// Grants every lease, or none, at rising epochs.
    #[derive(Default)]
    struct Granting {
        refuses: std::sync::atomic::AtomicBool,
        epoch: AtomicU64,
        changes: ChangeSignal,
    }

    #[async_trait]
    impl LeaseStore for Granting {
        async fn try_acquire(
            &self,
            _: &MemberId,
            name: &LeaseName,
            ttl: Duration,
        ) -> Result<Option<Grant>, LeaseError> {
            let granted = !self.refuses.load(Ordering::SeqCst);
            Ok(granted.then(|| Grant {
                name: name.clone(),
                epoch: self.epoch.fetch_add(1, Ordering::SeqCst) + 1,
                ttl,
            }))
        }

        async fn renew(
            &self,
            _: &MemberId,
            _: &[(LeaseName, u64)],
            _: &[Membership],
            _: Duration,
        ) -> Result<Renewal, LeaseError> {
            unreachable!("nothing runs the coordinator")
        }

        async fn release(&self, _: &MemberId, _: &LeaseName, _: u64) -> Result<(), LeaseError> {
            Ok(())
        }

        async fn withdraw(&self, _: &MemberId) -> Result<(), LeaseError> {
            Ok(())
        }

        async fn leave(&self, _: &MemberId) -> Result<(), LeaseError> {
            Ok(())
        }

        async fn list(&self) -> Result<ClusterView, LeaseError> {
            unreachable!("nothing lists")
        }

        fn change_token(&self) -> ChangeToken {
            self.changes.token()
        }

        async fn wait_change(&self, _: ChangeToken, _: Duration) -> Result<bool, LeaseError> {
            Ok(false)
        }
    }

    /// There is a new name for every replay, so nothing is kept of one that was refused, handed
    /// back, relinquished or lost once its task is done; the pause after a relinquish runs out.
    #[tokio::test(start_paused = true)]
    async fn replays_leave_nothing_behind() {
        let store = Arc::new(Granting::default());
        let (_handle, mut runner) = Coordinator::build(
            store.clone(),
            MemberId(Uuid::from_u128(1)),
            ClusterSettings::default(),
            vec![ScopeSpec {
                scope: "replays".into(),
                items: Vec::new(),
                kind: ScopeKind::Replays,
                digest: String::new(),
            }],
            CancellationToken::new(),
            Arc::new(TokioClock),
            Arc::new(NoObserver),
        )
        .unwrap();
        let name = |n: u32| LeaseName::Replay {
            id: format!("rp-{n}"),
        };
        store.refuses.store(true, Ordering::SeqCst);
        assert!(runner.acquire_on_demand(name(1)).await.is_none());
        assert!(runner.items.is_empty(), "refused");
        store.refuses.store(false, Ordering::SeqCst);

        let released = runner.acquire_on_demand(name(2)).await.unwrap();
        assert_eq!(runner.items.len(), 1);
        let command = Command::Release {
            name: name(2),
            epoch: released.epoch(),
        };
        runner.handle(command).await;
        assert!(runner.items.is_empty(), "handed back");

        let fenced = runner.acquire_on_demand(name(3)).await.unwrap();
        let relinquish = |guard: &LeaseGuard| Command::Relinquish {
            name: guard.name().clone(),
            epoch: guard.epoch(),
            reason: "fenced".into(),
        };
        runner.handle(relinquish(&fenced)).await;
        assert!(runner.items.is_empty(), "relinquished");
        assert!(runner.acquire_on_demand(name(3)).await.is_none(), "paused");

        // Lost: the entry stays until its task says that it has stopped.
        let lost = runner.acquire_on_demand(name(4)).await.unwrap();
        runner.drop_lost(|_| true);
        assert!(!lost.is_valid());
        assert_eq!(runner.items.len(), 1);
        runner.handle(relinquish(&lost)).await;
        assert!(runner.items.is_empty(), "lost, and stopped");
        assert!(runner.scopes[0].pending.is_empty());

        tokio::time::advance(2 * RELINQUISH_BACKOFF_MAX).await;
        let _held = runner.acquire_on_demand(name(5)).await.unwrap();
        assert!(runner.scopes[0].backoff.is_empty(), "the pauses are over");
    }
}
