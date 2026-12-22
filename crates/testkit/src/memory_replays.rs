use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::Mutex;
use walle_core::SourceId;
use walle_core::replay::{
    Replay, ReplayCounters, ReplayError, ReplayFailure, ReplayId, ReplaySpec, ReplayState,
    ReplayStore, replay_group,
};

use crate::MemoryLog;

/// In-memory `ReplayStore` for tests, holding ranges of a [`MemoryLog`]. Not durable.
///
/// Every call holds the replays' lock while it changes the log's consumer rows, so the two change
/// together for every caller of this store.
pub struct MemoryReplays {
    log: Arc<MemoryLog>,
    /// In id order: `rp-<n>` is at `n - 1`.
    replays: Mutex<Vec<Replay>>,
}

/// The store's clock: unix microseconds.
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

fn find<'a>(replays: &'a mut [Replay], id: &ReplayId) -> Result<&'a mut Replay, ReplayError> {
    replays
        .iter_mut()
        .find(|r| r.id == *id)
        .ok_or_else(|| ReplayError::NotFound(id.clone()))
}

impl MemoryReplays {
    /// The replays of `log`.
    pub fn new(log: Arc<MemoryLog>) -> Self {
        Self {
            log,
            replays: Mutex::default(),
        }
    }

    /// End replay `id` in `to`, if `check` allows it.
    async fn end(
        &self,
        id: &ReplayId,
        to: ReplayState,
        failure: Option<ReplayFailure>,
        check: impl FnOnce(&Replay, Option<&ReplayFailure>) -> Result<(), ReplayError> + Send,
    ) -> Result<Replay, ReplayError> {
        let mut replays = self.replays.lock().await;
        let replay = find(&mut replays, id)?;
        check(replay, failure.as_ref())?;
        let committed = self.log.release(&replay.group()).await;
        replay.set_cursors(&committed);
        replay.state = to;
        replay.failure = failure;
        replay.updated_at = now();
        replay.finished_at = Some(replay.updated_at);
        Ok(replay.clone())
    }
}

#[async_trait]
impl ReplayStore for MemoryReplays {
    async fn create(
        &self,
        namespace: &SourceId,
        spec: ReplaySpec,
        created_by: Option<&str>,
    ) -> Result<Replay, ReplayError> {
        spec.validate()?;
        let mut replays = self.replays.lock().await;
        let id = ReplayId(format!("rp-{}", replays.len() + 1));
        let group = replay_group(&spec.pipeline, &id);
        let ranges = self.log.hold(namespace, &group, &spec).await?;
        let at = now();
        let created = Replay {
            id,
            pipeline: spec.pipeline,
            target: spec.target,
            namespace: namespace.clone(),
            selection: spec.selection,
            ranges,
            tables: spec.tables,
            keys: spec.keys,
            rate: spec.rate,
            state: ReplayState::Pending,
            epoch: 0,
            counters: ReplayCounters::default(),
            failure: None,
            created_by: created_by.map(str::to_owned),
            created_at: at,
            updated_at: at,
            finished_at: None,
        };
        replays.push(created.clone());
        Ok(created)
    }

    async fn get(&self, id: &ReplayId) -> Result<Option<Replay>, ReplayError> {
        let replays = self.replays.lock().await;
        Ok(replays.iter().find(|r| r.id == *id).cloned())
    }

    async fn list(
        &self,
        pipeline: Option<&str>,
        states: &[ReplayState],
    ) -> Result<Vec<Replay>, ReplayError> {
        let replays = self.replays.lock().await;
        Ok(replays
            .iter()
            .filter(|r| pipeline.is_none_or(|p| r.pipeline == p))
            .filter(|r| states.is_empty() || states.contains(&r.state))
            .cloned()
            .collect())
    }

    async fn claim_running(&self, id: &ReplayId, epoch: u64) -> Result<Replay, ReplayError> {
        let mut replays = self.replays.lock().await;
        let replay = find(&mut replays, id)?;
        replay.check_open(Some(epoch))?;
        replay.state = ReplayState::Running;
        replay.epoch = epoch;
        replay.updated_at = now();
        Ok(replay.clone())
    }

    async fn progress(
        &self,
        id: &ReplayId,
        epoch: u64,
        delta: ReplayCounters,
    ) -> Result<(), ReplayError> {
        let mut replays = self.replays.lock().await;
        let replay = find(&mut replays, id)?;
        replay.check_running(epoch)?;
        replay.epoch = epoch;
        replay.counters.delivered += delta.delivered;
        replay.counters.filtered += delta.filtered;
        replay.counters.skipped += delta.skipped;
        replay.updated_at = now();
        Ok(())
    }

    async fn finish(
        &self,
        id: &ReplayId,
        epoch: u64,
        state: ReplayState,
        failure: Option<ReplayFailure>,
    ) -> Result<Replay, ReplayError> {
        self.end(id, state, failure, |replay, failure| {
            replay.check_finish(epoch, state, failure)
        })
        .await
    }

    async fn fail(&self, id: &ReplayId, failure: ReplayFailure) -> Result<Replay, ReplayError> {
        self.end(id, ReplayState::Failed, Some(failure), |replay, _| {
            replay.check_open(None)
        })
        .await
    }

    async fn cancel(&self, id: &ReplayId) -> Result<ReplayState, ReplayError> {
        self.end(id, ReplayState::Cancelled, None, |replay, _| {
            replay.check_open(None)
        })
        .await
        .map(|replay| replay.state)
    }
}
