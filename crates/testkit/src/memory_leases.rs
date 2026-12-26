use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use walle_core::cluster::{
    ChangeSignal, ChangeToken, ClusterView, FencingFloor, Grant, LeaseError, LeaseName, LeaseRow,
    LeaseStore, MemberId, MemberRow, Membership, Renewal, check_scopes,
};

/// How long after its expiry a member row is kept before a renewal deletes it, in `ttl`s.
const MEMBER_RETENTION_TTLS: i64 = 6;

type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

#[derive(Default)]
struct State {
    leases: BTreeMap<String, LeaseRow>,
    members: BTreeMap<(String, MemberId), MemberRow>,
    floors: BTreeMap<String, u64>,
}

/// In-memory `LeaseStore` for tests, with the semantics of the Postgres one on an injectable
/// clock (unix microseconds). Not durable.
pub struct MemoryLeases {
    state: Mutex<State>,
    clock: Clock,
    changes: ChangeSignal,
}

impl Default for MemoryLeases {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryLeases {
    /// On the system clock.
    pub fn new() -> Self {
        Self::with_clock(Arc::new(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
        }))
    }

    /// On `clock`, which returns unix microseconds.
    pub fn with_clock(clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        Self {
            state: Mutex::default(),
            clock,
            changes: ChangeSignal::new(),
        }
    }

    /// Records `epoch` as the highest epoch of the fencing state `name` is bounded by.
    pub fn set_floor(&self, name: &LeaseName, epoch: u64) {
        let key = match name.fencing_floor() {
            FencingFloor::Writers(writers) => writers[0].clone(),
            FencingFloor::Consumer { .. } | FencingFloor::Replay { .. } => name.as_key(),
        };
        self.state().floors.insert(key, epoch);
    }

    /// Records `epoch` as the epoch of the writer `writer` (`reader:<src>` or `backfill:<src>`).
    pub fn set_writer_floor(&self, writer: &str, epoch: u64) {
        self.state().floors.insert(writer.into(), epoch);
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn changed(&self) {
        self.changes.notify();
    }
}

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

fn view(state: &State, scopes: Option<&[&str]>) -> (Vec<MemberRow>, Vec<LeaseRow>) {
    let members = state
        .members
        .values()
        .filter(|m| scopes.is_none_or(|s| s.contains(&m.scope.as_str())))
        .cloned()
        .collect();
    (members, state.leases.values().cloned().collect())
}

#[async_trait]
impl LeaseStore for MemoryLeases {
    async fn try_acquire(
        &self,
        member: &MemberId,
        name: &LeaseName,
        ttl: Duration,
    ) -> Result<Option<Grant>, LeaseError> {
        let now = (self.clock)();
        let key = name.as_key();
        let mut state = self.state();
        let stored = state.leases.get(&key);
        if stored.is_some_and(|l| l.holder.is_some() && l.expires_at >= now) {
            return Ok(None);
        }
        let floor = match name.fencing_floor() {
            FencingFloor::Writers(writers) => writers
                .iter()
                .filter_map(|w| state.floors.get(w))
                .copied()
                .max(),
            FencingFloor::Consumer { .. } | FencingFloor::Replay { .. } => {
                state.floors.get(&key).copied()
            }
        }
        .unwrap_or(0);
        let from_stored = stored.map_or(0, |l| l.epoch + 1);
        let epoch = from_stored
            .max(u64::try_from(now / 1000).unwrap_or(0))
            .max(floor + 1);
        state.leases.insert(
            key.clone(),
            LeaseRow {
                name: key,
                holder: Some(*member),
                epoch,
                acquired_at: now,
                expires_at: now.saturating_add(micros(ttl)),
            },
        );
        Ok(Some(Grant {
            name: name.clone(),
            epoch,
            ttl,
        }))
    }

    async fn renew(
        &self,
        member: &MemberId,
        held: &[(LeaseName, u64)],
        memberships: &[Membership],
        ttl: Duration,
    ) -> Result<Renewal, LeaseError> {
        check_scopes(memberships)?;
        let token = self.changes.token();
        let now = (self.clock)();
        let expires_at = now.saturating_add(micros(ttl));
        let mut state = self.state();
        let (mut renewed, mut lost) = (Vec::new(), Vec::new());
        for (name, epoch) in held {
            match state.leases.get_mut(&name.as_key()) {
                Some(l) if l.holder == Some(*member) && l.epoch == *epoch => {
                    l.expires_at = expires_at;
                    renewed.push(name.clone());
                }
                _ => lost.push(name.clone()),
            }
        }
        let retention = micros(ttl).saturating_mul(MEMBER_RETENTION_TTLS);
        state
            .members
            .retain(|(_, m), row| m == member || row.expires_at >= now.saturating_sub(retention));
        let mut joined = false;
        for m in memberships {
            let key = (m.scope.clone(), *member);
            let joined_at = state.members.get(&key).map_or_else(
                || {
                    joined = true;
                    now
                },
                |row| row.joined_at,
            );
            state.members.insert(
                key,
                MemberRow {
                    scope: m.scope.clone(),
                    member: *member,
                    joined_at,
                    expires_at,
                    items: m.items.clone(),
                    digest: m.digest.clone(),
                },
            );
        }
        let scopes: Vec<&str> = memberships.iter().map(|m| m.scope.as_str()).collect();
        let (members, leases) = view(&state, Some(&scopes));
        drop(state);
        if joined {
            self.changed();
        }
        Ok(Renewal {
            token,
            renewed,
            lost,
            members,
            leases,
            now,
        })
    }

    async fn release(
        &self,
        member: &MemberId,
        name: &LeaseName,
        epoch: u64,
    ) -> Result<(), LeaseError> {
        let now = (self.clock)();
        let released = match self.state().leases.get_mut(&name.as_key()) {
            Some(l) if l.holder == Some(*member) && l.epoch == epoch => {
                l.holder = None;
                l.expires_at = now;
                true
            }
            _ => false,
        };
        if released {
            self.changed();
        }
        Ok(())
    }

    async fn withdraw(&self, member: &MemberId) -> Result<(), LeaseError> {
        let mut state = self.state();
        let before = state.members.len();
        state.members.retain(|(_, m), _| m != member);
        let changed = state.members.len() != before;
        drop(state);
        if changed {
            self.changed();
        }
        Ok(())
    }

    async fn leave(&self, member: &MemberId) -> Result<(), LeaseError> {
        let now = (self.clock)();
        let mut state = self.state();
        let before = state.members.len();
        state.members.retain(|(_, m), _| m != member);
        let mut changed = state.members.len() != before;
        for l in state.leases.values_mut() {
            if l.holder == Some(*member) {
                l.holder = None;
                l.expires_at = now;
                changed = true;
            }
        }
        drop(state);
        if changed {
            self.changed();
        }
        Ok(())
    }

    async fn list(&self) -> Result<ClusterView, LeaseError> {
        let token = self.changes.token();
        let now = (self.clock)();
        let (members, leases) = view(&self.state(), None);
        Ok(ClusterView {
            token,
            members,
            leases,
            now,
        })
    }

    fn change_token(&self) -> ChangeToken {
        self.changes.token()
    }

    async fn wait_change(&self, since: ChangeToken, timeout: Duration) -> Result<bool, LeaseError> {
        Ok(self.changes.wait(since, timeout).await)
    }
}
