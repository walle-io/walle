use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::Mutex;
use walle_core::SourceId;
use walle_core::log::ConsumerGroup;
use walle_core::replay::{
    LossReport, NO_LIMIT, Replay, ReplayCounters, ReplayError, ReplayFailure, ReplayId, ReplaySpec,
    ReplayState, ReplayStore, UndecodableKeys, Waiting, replay_group,
};

use crate::MemoryLog;

/// In-memory `ReplayStore` for tests, holding ranges of a [`MemoryLog`]. Not durable.
///
/// Every call holds the replays' lock while it changes the log's consumer rows, so the two change
/// together for every caller of this store.
pub struct MemoryReplays {
    log: Arc<MemoryLog>,
    /// In the order of their numbers: number `n` is at `n - 1`.
    replays: Mutex<Vec<Replay>>,
    faults: Faults,
}

/// What a test asked this store to get wrong.
#[derive(Default)]
struct Faults {
    /// `create` stores the replay and then fails.
    lose_create: AtomicBool,
    /// `cancel` ends the replay and then fails.
    lose_cancel: AtomicBool,
    /// A `cancel` that ends a replay makes every later read fail.
    fail_reads_after_cancel: AtomicBool,
    broken: AtomicBool,
    /// The next `get` or `list` is followed by the cancel of what it returned.
    cancel_after_read: AtomicBool,
}

impl Faults {
    fn check_reads(&self) -> Result<(), ReplayError> {
        match self.broken.load(Ordering::SeqCst) {
            true => Err(ReplayError::Backend("reads fail (test)".into())),
            false => Ok(()),
        }
    }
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
            faults: Faults::default(),
        }
    }

    /// Test hook: from now on `create` stores the replay and answers an error, as when the answer
    /// to a commit is lost.
    pub fn test_lose_create_answers(&self) {
        self.faults.lose_create.store(true, Ordering::SeqCst);
    }

    /// Test hook: from now on `cancel` ends the replay and answers an error, as when the answer
    /// to a commit is lost.
    pub fn test_lose_cancel_answers(&self) {
        self.faults.lose_cancel.store(true, Ordering::SeqCst);
    }

    /// Test hook: once a `cancel` has ended a replay, `get` and `list` fail.
    pub fn test_fail_reads_after_cancel(&self) {
        self.faults
            .fail_reads_after_cancel
            .store(true, Ordering::SeqCst);
    }

    /// Test hook: the next `get` or `list` answers, and then the replays it returned that have
    /// not ended are cancelled, as when one ends under a reader.
    pub fn test_cancel_after_next_read(&self) {
        self.faults.cancel_after_read.store(true, Ordering::SeqCst);
    }

    async fn cancel_after_read(&self, read: &[Replay]) {
        if self.faults.cancel_after_read.swap(false, Ordering::SeqCst) {
            for replay in read.iter().filter(|r| !r.state.is_terminal()) {
                self.cancel(&replay.id).await.expect("an open replay");
            }
        }
    }

    /// Test hook: the replay's keys no longer decode.
    pub async fn test_corrupt_keys(&self, id: &ReplayId) {
        let mut replays = self.replays.lock().await;
        find(&mut replays, id).expect("the replay exists").keys = Err(UndecodableKeys);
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
        replay.waiting = None;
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
        let id = ReplayId::generate(replays.len() as u64 + 1);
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
            keys: Ok(spec.keys),
            rate: spec.rate,
            state: ReplayState::Pending,
            epoch: 0,
            counters: ReplayCounters::default(),
            undelivered: Vec::new(),
            waiting: None,
            failure: None,
            created_by: created_by.map(str::to_owned),
            created_at: at,
            updated_at: at,
            finished_at: None,
        };
        replays.push(created.clone());
        if self.faults.lose_create.load(Ordering::SeqCst) {
            return Err(ReplayError::Backend("the answer was lost (test)".into()));
        }
        Ok(created)
    }

    async fn get(&self, id: &ReplayId) -> Result<Option<Replay>, ReplayError> {
        self.faults.check_reads()?;
        let replays = self.replays.lock().await;
        let found = replays.iter().find(|r| r.id == *id).cloned();
        drop(replays);
        self.cancel_after_read(found.as_slice()).await;
        found.map(|r| r.check_keys().map(|()| r)).transpose()
    }

    async fn list(
        &self,
        pipeline: Option<&str>,
        states: &[ReplayState],
    ) -> Result<Vec<Replay>, ReplayError> {
        self.faults.check_reads()?;
        let replays = self.replays.lock().await;
        let found: Vec<Replay> = replays
            .iter()
            .filter(|r| pipeline.is_none_or(|p| r.pipeline == p))
            .filter(|r| states.is_empty() || states.contains(&r.state))
            .cloned()
            .collect();
        drop(replays);
        self.cancel_after_read(&found).await;
        Ok(found)
    }

    async fn claim_running(
        &self,
        id: &ReplayId,
        epoch: u64,
        max_running: u32,
    ) -> Result<Replay, ReplayError> {
        let mut replays = self.replays.lock().await;
        let pipeline = find(&mut replays, id)?.pipeline.clone();
        let running = replays
            .iter()
            .filter(|r| r.pipeline == pipeline && r.state == ReplayState::Running && r.id != *id)
            .count();
        let replay = find(&mut replays, id)?;
        replay.check_claim(
            epoch,
            u32::try_from(running).unwrap_or(NO_LIMIT),
            max_running,
        )?;
        replay.state = ReplayState::Running;
        replay.epoch = epoch;
        replay.waiting = None;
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

    async fn set_waiting(
        &self,
        id: &ReplayId,
        epoch: u64,
        waiting: Option<&Waiting>,
    ) -> Result<(), ReplayError> {
        let mut replays = self.replays.lock().await;
        let replay = find(&mut replays, id)?;
        replay.check_running(epoch)?;
        replay.epoch = epoch;
        replay.waiting = waiting.cloned();
        replay.updated_at = now();
        Ok(())
    }

    async fn record_losses(
        &self,
        id: &ReplayId,
        epoch: u64,
        report: &LossReport,
    ) -> Result<(), ReplayError> {
        let mut replays = self.replays.lock().await;
        let replay = find(&mut replays, id)?;
        replay.add_losses(epoch, report);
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

    async fn cancel(&self, id: &ReplayId) -> Result<Replay, ReplayError> {
        let ended = self
            .end(id, ReplayState::Cancelled, None, |replay, _| {
                replay.check_open(None)
            })
            .await?;
        if self.faults.lose_cancel.load(Ordering::SeqCst) {
            return Err(ReplayError::Backend("the answer was lost (test)".into()));
        }
        if self.faults.fail_reads_after_cancel.load(Ordering::SeqCst) {
            self.faults.broken.store(true, Ordering::SeqCst);
        }
        Ok(ended)
    }

    /// Holds the replays' lock, as `create` does while it adds a replay and its rows.
    async fn release_ended(&self) -> Result<Vec<String>, ReplayError> {
        let replays = self.replays.lock().await;
        let mut released = Vec::new();
        for group in self.log.replay_groups().await {
            let open = |r: &Replay| !r.state.is_terminal() && r.group().0 == group;
            if !replays.iter().any(open) {
                self.log.release(&ConsumerGroup(group.clone())).await;
                released.push(group);
            }
        }
        Ok(released)
    }
}
