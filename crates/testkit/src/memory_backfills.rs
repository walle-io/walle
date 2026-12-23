use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::Mutex;
use walle_core::SourceId;
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone, KeySource, NewBackfill,
    RangeState, StartPlan, ThrottleView, push_gave_up_keys, single_range_cursor,
};
use walle_core::log::WriterLease;

/// In-memory `BackfillStore` for tests. Not durable.
pub struct MemoryBackfills {
    state: Mutex<State>,
}

struct State {
    next: u64,
    /// Keyed by sequence number, so iteration is in id order.
    rows: BTreeMap<u64, Backfill>,
    markers: HashSet<(SourceId, String)>,
    /// Stands in for `walle.writer_epochs` in fenced writes ([`MemoryBackfills::record_epoch`]).
    writer_epochs: HashMap<String, u64>,
    /// Each source's throttle, as last recorded.
    throttles: HashMap<SourceId, ThrottleView>,
}

impl MemoryBackfills {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                next: 1,
                rows: BTreeMap::new(),
                markers: HashSet::new(),
                writer_epochs: HashMap::new(),
                throttles: HashMap::new(),
            }),
        }
    }

    /// Record `epoch` for `writer`, as a reader's fence does in `walle.writer_epochs`; fenced
    /// writes check it (highest wins).
    pub async fn record_epoch(&self, writer: &str, epoch: u64) {
        let mut state = self.state.lock().await;
        let e = state.writer_epochs.entry(writer.to_owned()).or_insert(0);
        *e = (*e).max(epoch);
    }
}

impl Default for MemoryBackfills {
    fn default() -> Self {
        Self::new()
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

fn insert(state: &mut State, new: NewBackfill) -> Backfill {
    let n = state.next;
    state.next += 1;
    let at = now();
    let b = Backfill {
        id: format!("bf-{n}"),
        source_id: new.source_id,
        namespace: new.namespace,
        table: new.table,
        filter: new.filter,
        pipelines: new.pipelines,
        initial: new.initial,
        state: BackfillState::Pending,
        cursor: None,
        key: new.key,
        parallelism: new.parallelism,
        key_source: None,
        key_columns: None,
        ranges: Vec::new(),
        gave_up: 0,
        gave_up_keys: Vec::new(),
        rows: 0,
        chunks: 0,
        evicted: 0,
        estimated_rows: None,
        error: None,
        created_at: at,
        updated_at: at,
        finished_at: None,
    };
    state.rows.insert(n, b.clone());
    b
}

fn find<'a>(state: &'a mut State, id: &str) -> Result<&'a mut Backfill, BackfillError> {
    state
        .rows
        .values_mut()
        .find(|b| b.id == id)
        .ok_or_else(|| BackfillError::NotFound(id.into()))
}

fn invalid(b: &Backfill, to: BackfillState) -> BackfillError {
    BackfillError::InvalidTransition {
        id: b.id.clone(),
        from: b.state,
        to,
    }
}

/// `Fenced` once a newer epoch than `fence`'s is recorded for its writer.
fn check_fence(state: &State, id: &str, fence: Option<&WriterLease>) -> Result<(), BackfillError> {
    match fence {
        Some(fence)
            if state
                .writer_epochs
                .get(&fence.writer)
                .is_some_and(|recorded| *recorded > fence.epoch) =>
        {
            Err(BackfillError::Fenced {
                id: id.into(),
                writer: fence.writer.clone(),
                epoch: fence.epoch,
            })
        }
        _ => Ok(()),
    }
}

fn finish(b: &mut Backfill, to: BackfillState, at: i64) {
    b.state = to;
    b.updated_at = at;
    b.finished_at = Some(at);
}

#[async_trait]
impl BackfillStore for MemoryBackfills {
    async fn create(&self, new: NewBackfill) -> Result<Backfill, BackfillError> {
        Ok(insert(&mut *self.state.lock().await, new))
    }

    async fn create_initial(
        &self,
        source: &SourceId,
        initial: &str,
        pipelines: Option<Vec<String>>,
        tables: Vec<(String, String)>,
    ) -> Result<Vec<Backfill>, BackfillError> {
        let mut state = self.state.lock().await;
        if !state.markers.insert((source.clone(), initial.to_string())) {
            return Ok(Vec::new());
        }
        Ok(tables
            .into_iter()
            .map(|(namespace, table)| {
                insert(
                    &mut state,
                    NewBackfill {
                        source_id: source.clone(),
                        namespace,
                        table,
                        filter: None,
                        pipelines: pipelines.clone(),
                        initial: Some(initial.to_string()),
                        key: None,
                        parallelism: None,
                    },
                )
            })
            .collect())
    }

    async fn get(&self, id: &str) -> Result<Option<Backfill>, BackfillError> {
        let state = self.state.lock().await;
        Ok(state.rows.values().find(|b| b.id == id).cloned())
    }

    async fn list(
        &self,
        source: Option<&SourceId>,
        states: &[BackfillState],
    ) -> Result<Vec<Backfill>, BackfillError> {
        let state = self.state.lock().await;
        Ok(state
            .rows
            .values()
            .filter(|b| source.is_none_or(|s| &b.source_id == s))
            .filter(|b| states.is_empty() || states.contains(&b.state))
            .cloned()
            .collect())
    }

    async fn start(
        &self,
        id: &str,
        estimated_rows: Option<u64>,
        plan: StartPlan,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        if plan.ranges.is_empty() {
            return Err(BackfillError::EmptyPlan(id.to_owned()));
        }
        let mut state = self.state.lock().await;
        let fenced = check_fence(&state, id, fence);
        let b = find(&mut state, id)?;
        if !matches!(b.state, BackfillState::Pending | BackfillState::Running) {
            return Err(invalid(b, BackfillState::Running));
        }
        fenced?;
        b.state = BackfillState::Running;
        if estimated_rows.is_some() {
            b.estimated_rows = estimated_rows;
        }
        if b.ranges.is_empty() {
            b.key_source = Some(plan.key_source);
            b.key_columns = (!plan.key_columns.is_empty()).then_some(plan.key_columns);
            b.ranges = plan.ranges.into_iter().map(RangeState::new).collect();
        }
        b.updated_at = now();
        Ok(b.clone())
    }

    async fn chunk_done(
        &self,
        id: &str,
        range: u32,
        done: ChunkDone,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        let mut state = self.state.lock().await;
        let fenced = check_fence(&state, id, fence);
        let b = find(&mut state, id)?;
        let settled_to = if done.last {
            BackfillState::Completed
        } else {
            BackfillState::Running
        };
        if b.state != BackfillState::Running {
            return Err(invalid(b, settled_to));
        }
        fenced?;
        let Some(r) = b.ranges.iter_mut().find(|r| r.spec.no == range) else {
            return Err(BackfillError::NotFound(format!("{id} range {range}")));
        };
        let gave_up = r.apply(&done);
        b.cursor = single_range_cursor(&b.ranges);
        b.error = None;
        b.rows += done.rows;
        b.evicted += done.evicted;
        b.chunks += 1;
        b.gave_up += gave_up.count;
        push_gave_up_keys(&mut b.gave_up_keys, gave_up.keys);
        let at = now();
        if b.ranges.iter().all(RangeState::is_settled) {
            finish(b, BackfillState::Completed, at);
        } else {
            b.updated_at = at;
        }
        Ok(b.clone())
    }

    async fn record_key(
        &self,
        id: &str,
        key_source: KeySource,
        key_columns: Vec<String>,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        let mut state = self.state.lock().await;
        let fenced = check_fence(&state, id, fence);
        let b = find(&mut state, id)?;
        if b.state.is_terminal() {
            return Err(invalid(b, BackfillState::Running));
        }
        fenced?;
        if b.key_columns.is_none() && !key_columns.is_empty() {
            b.key_source = Some(key_source);
            b.key_columns = Some(key_columns);
            b.updated_at = now();
        }
        Ok(b.clone())
    }

    async fn note_error(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        let mut state = self.state.lock().await;
        let fenced = check_fence(&state, id, fence);
        let b = find(&mut state, id)?;
        if b.state.is_terminal() {
            return Err(invalid(b, BackfillState::Running));
        }
        fenced?;
        b.error = Some(error.into());
        b.updated_at = now();
        Ok(b.clone())
    }

    async fn fail(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        let mut state = self.state.lock().await;
        let fenced = check_fence(&state, id, fence);
        let b = find(&mut state, id)?;
        if b.state.is_terminal() {
            return Err(invalid(b, BackfillState::Failed));
        }
        fenced?;
        b.error = Some(error.into());
        finish(b, BackfillState::Failed, now());
        Ok(b.clone())
    }

    async fn cancel(&self, id: &str) -> Result<Backfill, BackfillError> {
        let mut state = self.state.lock().await;
        let b = find(&mut state, id)?;
        if b.state.is_terminal() {
            return Err(invalid(b, BackfillState::Cancelled));
        }
        finish(b, BackfillState::Cancelled, now());
        Ok(b.clone())
    }

    async fn record_throttle(
        &self,
        source: &SourceId,
        view: &ThrottleView,
        fence: Option<&WriterLease>,
    ) -> Result<(), BackfillError> {
        let mut state = self.state.lock().await;
        check_fence(&state, &source.0, fence)?;
        if state
            .throttles
            .get(source)
            .is_some_and(|recorded| !recorded.differs(view))
        {
            return Ok(());
        }
        let recorded = ThrottleView {
            updated_at: now(),
            ..view.clone()
        };
        state.throttles.insert(source.clone(), recorded);
        Ok(())
    }

    async fn throttle(&self, source: &SourceId) -> Result<Option<ThrottleView>, BackfillError> {
        Ok(self.state.lock().await.throttles.get(source).cloned())
    }
}
