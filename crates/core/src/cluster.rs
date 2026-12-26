//! Epoch-fenced leases and membership in the system DB (distributed mode, D3 and D4).
//!
//! A [`LeaseStore`] grants named leases (one reader per source, one holder per pipeline
//! partition, one runner per replay) with a TTL, and keeps the member registry the coordinator balances from.
//!
//! **Time.** Every timestamp in a value type is `i64` unix microseconds on the store's clock (for
//! Postgres the system DB's `clock_timestamp()`); callers never compare it with their own clock.
//!
//! **Epochs.** A grant's epoch is `greatest(stored + 1, store clock in unix milliseconds, floor +
//! 1)`, where `floor` is the highest epoch already recorded in the fencing state the lease
//! protects ([`FencingFloor`]). Epochs are therefore strictly increasing per lease name and above
//! anything a previous owner, in any mode, wrote.

use std::fmt;
use std::time::Duration;

pub mod assign;
pub mod coordinator;
pub mod guard;

pub use assign::{Candidate, assign};
pub use coordinator::{
    AcquiredLease, ClusterSettings, Coordinator, CoordinatorHandle, CoordinatorObserver,
    CoordinatorStatus, LeaseEvent, LeaseHandback, ScopeKind, ScopeSpec,
};
pub use guard::{GuardClock, GuardControl, LeaseGuard, ManualClock, TokioClock};

use async_trait::async_trait;
use tokio::sync::watch;
use uuid::Uuid;

/// How walle processes sharing one system DB divide the work (`cluster.mode`).
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum ClusterMode {
    /// Every process runs everything it is told to: one reader per source, one worker per
    /// pipeline, no leases.
    #[default]
    Single,
    /// Processes share the work through leases (one reader per source, partitions spread over
    /// the members).
    Distributed,
}

impl fmt::Display for ClusterMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ClusterMode::Single => "single",
            ClusterMode::Distributed => "distributed",
        })
    }
}

/// A cluster member: the instance id of a walle process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemberId(pub Uuid);

impl fmt::Display for MemberId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The name of a lease.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LeaseName {
    /// The reader leader of a source.
    Reader { source: String },
    /// The holder of one partition of a pipeline's consumer group.
    Partition { pipeline: String, partition: u32 },
    /// The runner of one replay.
    Replay { id: String },
}

/// The fencing state that bounds the epochs of a lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FencingFloor {
    /// The highest epoch among these writers in `writer_epochs`.
    Writers(Vec<String>),
    /// The epoch recorded for the consumer group and partition in `consumer_offsets`. A pipeline's
    /// consumer group is named by the pipeline id.
    Consumer { group: String, partition: u32 },
    /// The highest epoch recorded for a replay: in its `replays` row, by its runner's claim and
    /// progress, and in the `consumer_offsets` rows of its group, by its partitions.
    Replay { id: String },
}

impl LeaseName {
    /// The stable key stored in the lease table: `reader:<source>`,
    /// `partition:<pipeline>:<partition>` or `replay:<id>`.
    pub fn as_key(&self) -> String {
        match self {
            LeaseName::Reader { source } => format!("reader:{source}"),
            LeaseName::Partition {
                pipeline,
                partition,
            } => format!("partition:{pipeline}:{partition}"),
            LeaseName::Replay { id } => format!("replay:{id}"),
        }
    }

    /// The lease a stored key names: the inverse of [`as_key`](Self::as_key). `None` for a key
    /// of no such form or a partition that is not a number.
    pub fn from_key(key: &str) -> Option<LeaseName> {
        if let Some(source) = key.strip_prefix("reader:") {
            return Some(LeaseName::Reader {
                source: source.to_owned(),
            });
        }
        if let Some(id) = key.strip_prefix("replay:") {
            return Some(LeaseName::Replay { id: id.to_owned() });
        }
        let (pipeline, partition) = key.strip_prefix("partition:")?.rsplit_once(':')?;
        Some(LeaseName::Partition {
            pipeline: pipeline.to_owned(),
            partition: partition.parse().ok()?,
        })
    }

    /// Which fencing state bounds this lease's epochs.
    pub fn fencing_floor(&self) -> FencingFloor {
        match self {
            LeaseName::Reader { source } => FencingFloor::Writers(vec![
                format!("reader:{source}"),
                format!("backfill:{source}"),
            ]),
            LeaseName::Partition {
                pipeline,
                partition,
            } => FencingFloor::Consumer {
                group: pipeline.clone(),
                partition: *partition,
            },
            LeaseName::Replay { id } => FencingFloor::Replay { id: id.clone() },
        }
    }
}

/// A lease a member now holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    pub name: LeaseName,
    pub epoch: u64,
    pub ttl: Duration,
}

/// One row of the lease table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseRow {
    /// [`LeaseName::as_key`].
    pub name: String,
    /// `None` once released.
    pub holder: Option<MemberId>,
    pub epoch: u64,
    pub acquired_at: i64,
    pub expires_at: i64,
}

/// What a member publishes about itself in one scope (for example `workers:<pipeline>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Membership {
    pub scope: String,
    pub items: Vec<String>,
    pub digest: String,
}

/// One row of the member table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberRow {
    pub scope: String,
    pub member: MemberId,
    /// When the member first joined the scope; a renewal keeps it.
    pub joined_at: i64,
    pub expires_at: i64,
    pub items: Vec<String>,
    pub digest: String,
}

/// What [`LeaseStore::renew`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Renewal {
    /// Taken before the statement that read this view: pass it to
    /// [`LeaseStore::wait_change`] to wait for anything newer.
    pub token: ChangeToken,
    /// The leases still held at the given epoch, now extended.
    pub renewed: Vec<LeaseName>,
    /// The leases that are not held by the member at the given epoch any more.
    pub lost: Vec<LeaseName>,
    /// Every row of the scopes the member is in, ordered by scope then member, expired ones that
    /// are not yet cleaned up included (judge liveness by `expires_at` against `now`).
    pub members: Vec<MemberRow>,
    /// Every lease row, ordered by name, as of this renewal.
    pub leases: Vec<LeaseRow>,
    /// The store's clock.
    pub now: i64,
}

/// Every member row and every lease row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterView {
    /// Taken before the read: pass it to [`LeaseStore::wait_change`] to wait for anything newer.
    pub token: ChangeToken,
    /// Ordered by scope then member.
    pub members: Vec<MemberRow>,
    /// Ordered by name.
    pub leases: Vec<LeaseRow>,
    /// The store's clock.
    pub now: i64,
}

#[derive(Debug, thiserror::Error)]
pub enum LeaseError {
    #[error("lease store: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
    /// [`LeaseStore::renew`] was given the same scope twice; nothing was written.
    #[error("lease store: duplicate membership scope {0:?}")]
    DuplicateScope(String),
}

/// The first scope that appears twice in `memberships`, as the error `renew` rejects them with.
pub fn check_scopes(memberships: &[Membership]) -> Result<(), LeaseError> {
    let mut seen = std::collections::BTreeSet::new();
    match memberships.iter().find(|m| !seen.insert(m.scope.as_str())) {
        Some(m) => Err(LeaseError::DuplicateScope(m.scope.clone())),
        None => Ok(()),
    }
}

/// An opaque snapshot of a store's change counter, taken by [`LeaseStore::change_token`] (and
/// returned by `renew` and `list`) before a caller reads the view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeToken(u64);

/// How a [`LeaseStore`] implements [`LeaseStore::wait_change`]: a version bumped on every change.
/// Each caller holds its own [`ChangeToken`], so callers never hide changes from each other.
#[derive(Debug)]
pub struct ChangeSignal {
    version: watch::Sender<u64>,
}

impl Default for ChangeSignal {
    fn default() -> Self {
        Self::new()
    }
}

impl ChangeSignal {
    pub fn new() -> Self {
        Self {
            version: watch::channel(0).0,
        }
    }

    /// A change happened (or may have).
    pub fn notify(&self) {
        self.version.send_modify(|v| *v += 1);
    }

    /// The current version. Take it before reading the view.
    pub fn token(&self) -> ChangeToken {
        ChangeToken(*self.version.borrow())
    }

    /// `true` when the version is past `since`, now or within `timeout`.
    pub async fn wait(&self, since: ChangeToken, timeout: Duration) -> bool {
        let mut rx = self.version.subscribe();
        if *rx.borrow_and_update() > since.0 {
            return true;
        }
        matches!(
            tokio::time::timeout(timeout, rx.changed()).await,
            Ok(Ok(()))
        )
    }
}

#[async_trait]
pub trait LeaseStore: Send + Sync {
    /// Takes the lease when its row is absent, released or expired on the store's clock; `None`
    /// when another holder (or the member itself) holds it unexpired. The epoch is
    /// `greatest(stored + 1, clock millis, floor + 1)`.
    async fn try_acquire(
        &self,
        member: &MemberId,
        name: &LeaseName,
        ttl: Duration,
    ) -> Result<Option<Grant>, LeaseError>;

    /// In one round trip: extends every lease in `held` that `member` still holds at that epoch
    /// (to now + `ttl`), upserts every membership (expiring at now + `ttl`), removes members
    /// expired for more than six `ttl`s, and returns the current view.
    ///
    /// A lease still held by `member` at that epoch is renewed even past its `expires_at`,
    /// provided nobody took it. An observer must therefore never treat an expired-but-held row
    /// as free: act only on a successful [`try_acquire`](Self::try_acquire).
    ///
    /// Errors are transient: callers retry on the next interval, a deadlock abort between
    /// concurrent renewals included. `memberships` must not contain a scope twice
    /// ([`LeaseError::DuplicateScope`], nothing written).
    async fn renew(
        &self,
        member: &MemberId,
        held: &[(LeaseName, u64)],
        memberships: &[Membership],
        ttl: Duration,
    ) -> Result<Renewal, LeaseError>;

    /// Releases the lease if `member` holds it at `epoch`: no holder, expired now, epoch kept.
    /// Wakes [`wait_change`](Self::wait_change). Not an error when it is not held.
    async fn release(
        &self,
        member: &MemberId,
        name: &LeaseName,
        epoch: u64,
    ) -> Result<(), LeaseError>;

    /// The start of a clean stop: deletes the member's memberships and wakes
    /// [`wait_change`](Self::wait_change), so the other members stop targeting items to it and
    /// take what it releases at once. Its leases stay held, and renewable (with no memberships),
    /// until it releases them or [`leave`](Self::leave)s. Not an error when it has none.
    async fn withdraw(&self, member: &MemberId) -> Result<(), LeaseError>;

    /// A clean stop: deletes the member's memberships and releases its leases.
    async fn leave(&self, member: &MemberId) -> Result<(), LeaseError>;

    /// Every member and lease row, for the API and CLI.
    async fn list(&self) -> Result<ClusterView, LeaseError>;

    /// The store's change counter now. Take it **before** reading the view you will act on
    /// (`renew` and `list` return one taken before their read).
    fn change_token(&self) -> ChangeToken;

    /// Resolves with `true` as soon as a lease was released or a member joined or left after
    /// `since` was taken (at once when that already happened), with `false` on `timeout`. So
    /// "take a token, read the view, wait" never sleeps through a change after the read, whatever
    /// other callers of the same store do. Spurious wakeups are allowed. Notifications can be
    /// missed while a networked store reconnects, so callers also poll with timeouts.
    async fn wait_change(&self, since: ChangeToken, timeout: Duration) -> Result<bool, LeaseError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_round_trip() {
        for name in [
            LeaseName::Reader {
                source: "main".into(),
            },
            LeaseName::Reader {
                source: "a:b".into(),
            },
            LeaseName::Partition {
                pipeline: "a:b".into(),
                partition: 3,
            },
            LeaseName::Replay {
                id: "rp-7-4f2a9c1e".into(),
            },
        ] {
            assert_eq!(LeaseName::from_key(&name.as_key()), Some(name));
        }
        assert_eq!(LeaseName::from_key("partition:p:x"), None);
        assert_eq!(LeaseName::from_key("partition:p"), None);
        assert_eq!(LeaseName::from_key("other"), None);
    }

    #[test]
    fn keys_and_floors() {
        let reader = LeaseName::Reader {
            source: "main".into(),
        };
        assert_eq!(reader.as_key(), "reader:main");
        assert_eq!(
            reader.fencing_floor(),
            FencingFloor::Writers(vec!["reader:main".into(), "backfill:main".into()])
        );
        let partition = LeaseName::Partition {
            pipeline: "orders".into(),
            partition: 3,
        };
        assert_eq!(partition.as_key(), "partition:orders:3");
        assert_eq!(
            partition.fencing_floor(),
            FencingFloor::Consumer {
                group: "orders".into(),
                partition: 3
            }
        );
        let replay = LeaseName::Replay { id: "rp-7".into() };
        assert_eq!(replay.as_key(), "replay:rp-7");
        assert_eq!(
            replay.fencing_floor(),
            FencingFloor::Replay { id: "rp-7".into() }
        );
    }
}
