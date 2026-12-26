//! Why an open replay does not move: what its runner stored ([`Replay::waiting`]), if that runner
//! still lives, and what no runner has to say, read where it is decided.
//!
//! - **Paused**: the pipeline's control row. It holds with no runner at all, it says since when to
//!   the microsecond, and a pause ends in the same place, so no copy of it can be out of date.
//! - **At the limit**: a Pending replay while as many of its pipeline are Running as
//!   `log.replay.max_running` of this config allows, by the count the store claims by; or a Running
//!   one that nobody runs, beyond the oldest that many, which is how the runners resume them after
//!   the limit was lowered.
//! - **No instance**: no live member lists what the replay goes to, which is what the runners go
//!   by; in single mode, no live worker has its pipeline.

use std::collections::HashMap;

use walle_core::cluster::{ClusterView, LeaseName};
use walle_core::control::PipelineControl;
use walle_core::instances::{InstanceListing, is_stale};
use walle_core::replay::{
    REPLAYS_SCOPE, Replay, ReplayId, ReplayState, WaitReason, Waiting, target_item,
};

use super::{Deps, OpError, STORE, unavailable};

/// Who runs a replay now.
enum Runner {
    /// The runner of the epoch in its record, as far as anybody can tell.
    Its,
    /// Nobody yet; a live instance can.
    Nobody,
    /// Nobody, and no live instance can.
    None,
}

/// What decides why replays wait, read once for all of them.
pub(super) struct Causes {
    controls: HashMap<String, PipelineControl>,
    /// The Running replays, by pipeline, oldest first.
    running: HashMap<String, Vec<ReplayId>>,
    max_running: usize,
    /// `Some` in distributed mode.
    cluster: Option<ClusterView>,
    instances: InstanceListing,
}

impl Causes {
    pub(super) async fn read(deps: Deps<'_>) -> Result<Self, OpError> {
        let controls = deps.controls.all().await;
        let controls = controls.map_err(|e| unavailable("pipeline controls unavailable", &e))?;
        let running = deps.replays.list(None, &[ReplayState::Running]).await;
        let mut by_pipeline: HashMap<String, Vec<ReplayId>> = HashMap::new();
        for replay in running.map_err(|e| unavailable(STORE, &e))? {
            (by_pipeline.entry(replay.pipeline).or_default()).push(replay.id);
        }
        let cluster = match deps.cluster {
            None => None,
            Some(source) => {
                let view = source.view().await;
                Some(view.map_err(|e| unavailable("cluster view unavailable", &e))?)
            }
        };
        let instances = deps.instances.list().await;
        Ok(Self {
            controls: (controls.into_iter())
                .map(|c| (c.pipeline.clone(), c))
                .collect(),
            running: by_pipeline,
            max_running: usize::try_from(deps.catalog.log.replay_max_running).unwrap_or(usize::MAX),
            cluster,
            instances: instances.map_err(|e| unavailable("instance registry unavailable", &e))?,
        })
    }

    /// Why `replay` waits, if it is known to.
    pub(super) fn of(&self, replay: &Replay) -> Option<Waiting> {
        if replay.state.is_terminal() {
            return None;
        }
        let waits = |reason, since| Waiting {
            reason,
            since,
            attempts: None,
            partition: None,
            detail: None,
        };
        let control = self.controls.get(&replay.pipeline);
        if let Some(control) = control.filter(|c| c.paused) {
            // One created during the pause has waited since then only.
            let since = control.changed_at.max(replay.created_at);
            return Some(waits(WaitReason::Paused, since));
        }
        let pending = replay.state == ReplayState::Pending;
        // Lowered below what runs, the limit lets only the oldest be resumed.
        let running = self.running.get(&replay.pipeline);
        let running = running.map_or(&[][..], Vec::as_slice);
        let over = || {
            running
                .iter()
                .skip(self.max_running)
                .any(|id| *id == replay.id)
        };
        match self.runner(replay) {
            Runner::None => {
                // The last that is known of a run, if there was one.
                let since = match pending {
                    true => replay.created_at,
                    false => replay.updated_at,
                };
                Some(waits(WaitReason::NoInstance, since))
            }
            _ if pending => (running.len() >= self.max_running)
                .then(|| waits(WaitReason::MaxRunning, replay.created_at)),
            Runner::Its if replay.waiting.is_some() => replay.waiting.clone(),
            // Under a lease it runs, whatever this config's limit is.
            Runner::Its if self.cluster.is_some() => None,
            // What its last run waited for is not told: the next one will say.
            Runner::Its | Runner::Nobody => {
                over().then(|| waits(WaitReason::MaxRunning, replay.updated_at))
            }
        }
    }

    fn runner(&self, replay: &Replay) -> Runner {
        let Some(view) = &self.cluster else {
            return self.single(replay);
        };
        let key = LeaseName::Replay {
            id: replay.id.0.clone(),
        }
        .as_key();
        let mut leases = view.leases.iter().filter(|l| l.name == key);
        if let Some(lease) = leases.find(|l| l.holder.is_some() && l.expires_at > view.now) {
            // Taken over, and not claimed yet: what the record says is the last run's.
            return match lease.epoch == replay.epoch {
                true => Runner::Its,
                false => Runner::Nobody,
            };
        }
        let target = replay.target.as_deref();
        let item = target_item(&replay.namespace.0, &replay.pipeline, target);
        let able = view.members.iter().any(|m| {
            m.scope == REPLAYS_SCOPE && m.expires_at > view.now && m.items.contains(&item)
        });
        if able { Runner::Nobody } else { Runner::None }
    }

    /// In single mode one process runs every replay, under no lease. It wrote the reason if it was
    /// already there when the wait began, by its own clock.
    fn single(&self, replay: &Replay) -> Runner {
        let listing = &self.instances;
        let live = listing.instances.iter().filter(|i| {
            !is_stale(listing.now, i.last_seen)
                && i.roles.iter().any(|r| r == "worker")
                && i.report.pipelines.contains(&replay.pipeline)
        });
        let since = replay.waiting.as_ref().map_or(i64::MAX, |w| w.since);
        let mut able = false;
        for instance in live {
            if instance.started_at <= since {
                return Runner::Its;
            }
            able = true;
        }
        if able { Runner::Nobody } else { Runner::None }
    }
}
