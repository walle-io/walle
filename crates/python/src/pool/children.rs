//! A pool's children (plan 16e W7, W8, W9, W12): the free ones, the busy ones and the ones
//! starting, the supervisor thread that starts and stops them to follow `hold` (or a dry run's
//! idle time), the memory sampler, and the re-checks children get before their next call.
//!
//! One mutex holds the state and one condvar signals every change of it: a child freed, started
//! or dead, `hold`, a call waiting, the stop. A caller takes a free child ([`Pool::acquire`]),
//! uses it without the lock, and gives it back ([`Lease`]'s drop) or reports it dead
//! ([`Lease::died`]). The supervisor starts each missing child on a thread of its own, so a
//! slow import never holds the others back.
//!
//! A child that dies under a call is replaced at once (W8: "a child that dies is replaced"); a
//! child that fails to start is retried after [`Backoff`] (1 s doubling to 30 s), reset once a
//! child lived [`BACKOFF_RESET`]. While a held pool has no live child, it is degraded.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use opentelemetry::KeyValue;
use walle_core::Kill;
use walle_telemetry::PoolMetrics;

use super::supervisor::{BACKOFF_RESET, Backoff, ChildProc, ChildSpec, Killer, LOAD_TIMEOUT};
use super::wire::{FromChild, ToChild, WireRouteField};
use crate::checks::{Checks, DryRuns, LoadSpec, Regenerated};

/// How often each live child's resident memory is read (W9).
pub const SAMPLE_EVERY: Duration = Duration::from_secs(1);

/// The longest a child may take over a re-check's stubs and dry runs.
const RECHECK_TIMEOUT: Duration = LOAD_TIMEOUT;

/// What a pool is given ([`super::step::PoolOptions`] without the size check).
pub(super) struct Settings {
    pub size: usize,
    pub max_memory: Option<u64>,
    pub lazy_idle: Option<Duration>,
    pub metrics: Option<PoolMetrics>,
}

/// A pipeline's children and what starts them.
pub(super) struct Pool {
    spec: ChildSpec,
    checks: Arc<Checks>,
    settings: Settings,
    pipeline: [KeyValue; 1],
    state: Mutex<State>,
    /// Every change of `state`.
    changed: Condvar,
}

struct State {
    /// The partitions the worker holds (`hold`); unused by a dry run's pool.
    held: usize,
    /// The free children.
    idle: Vec<Slot>,
    /// The children a caller holds, by id: their pid and a way to kill them (memory).
    busy: HashMap<u64, (u32, Killer)>,
    /// Children starting.
    starting: usize,
    next_id: u64,
    backoff: Backoff,
    /// No child starts before this (a failed start's backoff).
    not_before: Option<Instant>,
    /// Why the last child died or failed to start, one line: the degraded reason's.
    last_reason: String,
    /// Children that died and are not replaced yet: their replacements are restarts.
    deaths: usize,
    /// Callers waiting for a child; `fresh`: those that need one that served no call (W9).
    waiting: usize,
    fresh_waiting: usize,
    /// The latest re-check's regenerated stubs, and its generation: a child of an older one
    /// gets it before its next call.
    generation: u64,
    regenerated: Option<Arc<Regenerated>>,
    /// A dry run's pool: when a call last started or ended.
    last_call: Option<Instant>,
    stopped: bool,
}

/// A live child, with what it was sent.
pub(super) struct Slot {
    pub child: ChildProc,
    id: u64,
    /// The schemas it holds, `(namespace, table, version)`.
    pub schemas: HashSet<(String, String, u32)>,
    /// The route fields it was sent last.
    pub route_fields: Option<Vec<WireRouteField>>,
    /// The re-check generation its stubs are of.
    generation: u64,
}

/// No child will come for the caller: the pool stopped, or (for a call) it holds no partition.
#[derive(Debug)]
pub(super) struct Stopped;

/// A child a caller holds; given back to the pool on drop.
pub(super) struct Lease<'a> {
    pool: &'a Pool,
    slot: Option<Slot>,
}

impl Lease<'_> {
    pub fn slot(&mut self) -> &mut Slot {
        self.slot.as_mut().expect("held until dropped")
    }

    /// The child died, or was killed, for `kill` under `function` (`""`: under no call): it is
    /// counted and replaced. A child still running is killed first.
    pub fn died(mut self, kill: Kill, function: &str) {
        let mut slot = self.slot.take().expect("held until dropped");
        // A child that answered out of turn is still running: kill it (no-op if it is dead).
        slot.child.kill(kill);
        self.pool.died(slot, kill, function);
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.pool.release(slot);
        }
    }
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Pool {
    pub fn new(checks: Arc<Checks>, spec: ChildSpec, settings: Settings) -> Pool {
        Pool {
            pipeline: [KeyValue::new("pipeline", spec.pipeline.clone())],
            spec,
            checks,
            settings,
            state: Mutex::new(State {
                held: 0,
                idle: Vec::new(),
                busy: HashMap::new(),
                starting: 0,
                next_id: 0,
                backoff: Backoff::new(),
                not_before: None,
                last_reason: "starting".to_owned(),
                deaths: 0,
                waiting: 0,
                fresh_waiting: 0,
                generation: 0,
                regenerated: None,
                last_call: None,
                stopped: false,
            }),
            changed: Condvar::new(),
        }
    }

    pub fn pipeline(&self) -> &str {
        &self.spec.pipeline
    }

    /// Whether this is a dry run's pool.
    pub fn lazy(&self) -> bool {
        self.settings.lazy_idle.is_some()
    }

    /// The worker holds `partitions` of the pipeline: the pool keeps `min(size, partitions)`
    /// children. Ignored by a dry run's pool.
    pub fn hold(&self, partitions: usize) {
        if self.lazy() {
            return;
        }
        let mut state = lock(&self.state);
        state.held = partitions;
        let target = self.target(&state);
        state.deaths = state.deaths.min(target);
        self.changed.notify_all();
    }

    /// The pool's degraded reason while it holds partitions and has no live child (W8).
    pub fn degraded_reason(&self) -> Option<String> {
        let state = lock(&self.state);
        (!self.lazy() && state.held > 0 && state.idle.is_empty() && state.busy.is_empty())
            .then(|| format!("python pool: no live worker ({})", state.last_reason))
    }

    /// The live children's pids.
    pub fn pids(&self) -> Vec<u32> {
        let state = lock(&self.state);
        let mut pids: Vec<u32> = state.idle.iter().map(|s| s.child.pid()).collect();
        pids.extend(state.busy.values().map(|(pid, _)| *pid));
        pids
    }

    /// Stops the pool: no further call is served, and the supervisor stops every child.
    pub fn stop(&self) {
        lock(&self.state).stopped = true;
        self.changed.notify_all();
    }

    /// The children the pool should keep now.
    fn target(&self, state: &State) -> usize {
        if state.stopped {
            return 0;
        }
        match self.settings.lazy_idle {
            // A dry run's pool: one child while calls come, none once idle (W11).
            Some(idle) => {
                let active = state.waiting > 0
                    || !state.busy.is_empty()
                    || state.last_call.is_some_and(|t| t.elapsed() < idle);
                usize::from(active)
            }
            None => self.settings.size.min(state.held),
        }
    }

    fn gauge(&self, state: &State) {
        if let Some(metrics) = &self.settings.metrics {
            let live = state.idle.len() + state.busy.len();
            metrics
                .workers
                .record(i64::try_from(live).unwrap_or(i64::MAX), &self.pipeline);
        }
    }

    /// Takes a free child, waiting for one; `fresh`: only one that served no call (W9).
    /// `starts`: a call, whose wait starts a dry run's child and which `hold(0)` releases (R7);
    /// a re-check's verdict waits for a child without starting one, until the pool stops.
    /// Waiting is not charged to any timeout (W6).
    pub fn acquire(&self, fresh: bool, starts: bool) -> Result<Lease<'_>, Stopped> {
        let mut state = lock(&self.state);
        state.waiting += usize::from(starts);
        state.fresh_waiting += usize::from(fresh);
        self.changed.notify_all();
        let taken = loop {
            // The worker holds no partition (it stops): a call waits for no child (R7). A
            // held pool with no live child keeps its callers waiting (W8).
            if state.stopped || (starts && !self.lazy() && state.held == 0) {
                break Err(Stopped);
            }
            if starts && self.lazy() {
                state.last_call = Some(Instant::now());
            }
            if let Some(i) = pick(&state, fresh) {
                let slot = state.idle.swap_remove(i);
                state
                    .busy
                    .insert(slot.id, (slot.child.pid(), slot.child.killer()));
                break Ok(slot);
            }
            if fresh {
                self.recycle(&mut state);
            }
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        };
        state.waiting -= usize::from(starts);
        state.fresh_waiting -= usize::from(fresh);
        taken.map(|slot| Lease {
            pool: self,
            slot: Some(slot),
        })
    }

    /// A caller waits for a fresh child and none is free or coming: a free used child is
    /// stopped, so the supervisor starts a fresh one in its place.
    fn recycle(&self, state: &mut State) {
        let live = state.idle.len() + state.busy.len() + state.starting;
        if state.starting > 0
            || live < self.target(state)
            || state.idle.iter().any(|s| s.child.calls_served() == 0)
        {
            return;
        }
        if let Some(i) = state.idle.iter().position(|s| s.child.calls_served() > 0) {
            let slot = state.idle.swap_remove(i);
            self.gauge(state);
            stop_in_background(slot.child);
            self.changed.notify_all();
        }
    }

    fn release(&self, slot: Slot) {
        let mut state = lock(&self.state);
        state.busy.remove(&slot.id);
        if self.lazy() {
            state.last_call = Some(Instant::now());
        }
        state.idle.push(slot);
        self.changed.notify_all();
    }

    fn died(&self, slot: Slot, kill: Kill, function: &str) {
        if let Some(metrics) = &self.settings.metrics {
            metrics.kills.add(
                1,
                &[
                    self.pipeline[0].clone(),
                    KeyValue::new("function", function.to_owned()),
                    KeyValue::new("reason", kill.as_str()),
                ],
            );
        }
        let mut state = lock(&self.state);
        state.busy.remove(&slot.id);
        if slot.child.age() >= BACKOFF_RESET {
            state.backoff = Backoff::new();
        }
        state.last_reason = kill.as_str().to_owned();
        state.deaths += 1;
        self.gauge(&state);
        self.changed.notify_all();
    }

    /// The latest re-check's stubs, if `slot` has not had them: sent (W5). `Err`: the child
    /// died over them.
    pub fn catch_up(&self, slot: &mut Slot) -> Result<(), Kill> {
        let (generation, regenerated) = {
            let state = lock(&self.state);
            match &state.regenerated {
                Some(r) if slot.generation < state.generation => (state.generation, Arc::clone(r)),
                _ => return Ok(()),
            }
        };
        // The stubs, tables and schemas only: the dry runs ran in one child, `apply`'s (W5).
        let regenerated = Regenerated {
            dry_runs: Vec::new(),
            ..Regenerated::clone(&regenerated)
        };
        self.send_recheck(slot, generation, &regenerated)?;
        Ok(())
    }

    fn send_recheck(
        &self,
        slot: &mut Slot,
        generation: u64,
        regenerated: &Regenerated,
    ) -> Result<DryRuns, Kill> {
        let message = ToChild::Recheck(regenerated.clone());
        match slot.child.request(&message, Some(RECHECK_TIMEOUT))? {
            FromChild::Rechecked(results) => {
                slot.generation = slot.generation.max(generation);
                slot.schemas.extend(
                    regenerated
                        .schemas
                        .iter()
                        .map(|s| (s.namespace.clone(), s.table.clone(), s.version)),
                );
                Ok(results)
            }
            other => {
                tracing::warn!(
                    pipeline = %self.spec.pipeline,
                    child = slot.child.pid(),
                    "python worker answered a re-check with {other:?}"
                );
                Err(Kill::Crash)
            }
        }
    }

    /// [`Checks::recheck`]'s `apply` (W5): every live child gets `regenerated` before its next
    /// call; the dry runs' verdict comes from the first child free to run them, waiting for one
    /// when none is live (a child started meanwhile loads the newest stubs, then runs them).
    /// Runs on the step's check thread, so calls never wait for it.
    pub fn apply(&self, regenerated: &Regenerated) -> DryRuns {
        let regenerated = Arc::new(regenerated.clone());
        let generation = {
            let mut state = lock(&self.state);
            state.generation += 1;
            state.regenerated = Some(Arc::clone(&regenerated));
            state.generation
        };
        if regenerated.dry_runs.is_empty() {
            return Vec::new();
        }
        let all = |reason: String| {
            regenerated
                .dry_runs
                .iter()
                .map(|j| (*j, Err(reason.clone())))
                .collect()
        };
        let Ok(mut lease) = self.acquire(false, false) else {
            return all("dry run: the python pool stopped".to_owned());
        };
        match self.send_recheck(lease.slot(), generation, &regenerated) {
            Ok(results) => results,
            Err(kill) => {
                lease.died(kill, "");
                all(format!(
                    "dry run: its python worker was killed ({})",
                    kill.as_str()
                ))
            }
        }
    }

    /// A child's load spec: the newest stubs and schemas ([`Checks::load_spec`]), without the
    /// load's dry runs. A child that loads them was checked by them already: at start (W8's
    /// load child), or by the re-check that brought them, whose verdict a failing dry run is
    /// (P6, R6); failing the load instead would crash-loop the pool.
    fn load_spec(&self) -> LoadSpec {
        let mut spec = self.checks.load_spec();
        for f in &mut spec.functions {
            f.dry_run.clear();
        }
        spec
    }

    /// The supervisor (one thread per pool): starts the missing children, stops the surplus
    /// ones, until the pool stops and its children are gone.
    pub fn supervise(self: &Arc<Self>) {
        let mut state = lock(&self.state);
        loop {
            let target = self.target(&state);
            let live = state.idle.len() + state.busy.len() + state.starting;
            if live > target && !state.idle.is_empty() {
                // The child that served the most calls goes first.
                let i = (0..state.idle.len())
                    .max_by_key(|i| state.idle[*i].child.calls_served())
                    .expect("not empty");
                let slot = state.idle.swap_remove(i);
                self.gauge(&state);
                drop(state);
                stop_in_background(slot.child);
                state = lock(&self.state);
                continue;
            }
            if state.stopped
                && state.idle.is_empty()
                && state.busy.is_empty()
                && state.starting == 0
            {
                return;
            }
            let now = Instant::now();
            let due = state.not_before.is_none_or(|t| t <= now);
            if live < target && due {
                state.starting += 1;
                let generation = state.generation;
                let pool = Arc::clone(self);
                let started = std::thread::Builder::new()
                    .name("walle-python-pool-start".to_owned())
                    .spawn(move || pool.start(generation));
                if started.is_err() {
                    drop(state);
                    self.start(generation);
                    state = lock(&self.state);
                }
                continue;
            }
            // Until something changes, the next start is due, or a dry run's child goes idle.
            let mut wake = Duration::from_secs(1);
            if live < target
                && let Some(t) = state.not_before
            {
                wake = wake.min(t.saturating_duration_since(now));
            }
            if let (Some(idle), Some(last)) = (self.settings.lazy_idle, state.last_call) {
                let end = (last + idle).saturating_duration_since(now);
                if !end.is_zero() {
                    wake = wake.min(end);
                }
            }
            state = self
                .changed
                .wait_timeout(state, wake.max(Duration::from_millis(1)))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Starts one child (counted in `starting`), as of re-check `generation`.
    fn start(&self, generation: u64) {
        let spec = ChildSpec {
            load: self.load_spec(),
            ..self.spec.clone()
        };
        let started = Instant::now();
        let result = ChildProc::spawn(&spec);
        let mut state = lock(&self.state);
        state.starting -= 1;
        match result {
            Ok(child) => {
                if state.deaths > 0 {
                    state.deaths -= 1;
                    if let Some(metrics) = &self.settings.metrics {
                        metrics.restarts.add(1, &self.pipeline);
                    }
                }
                state.not_before = None;
                let id = state.next_id;
                state.next_id += 1;
                state.idle.push(Slot {
                    child,
                    id,
                    schemas: HashSet::new(),
                    route_fields: None,
                    generation,
                });
                self.gauge(&state);
            }
            Err(reason) => {
                let now = Instant::now();
                let delay = state.backoff.delay(started, now);
                state.not_before = Some(now + delay);
                state.last_reason = reason.lines().next().unwrap_or_default().to_owned();
                tracing::warn!(
                    pipeline = %self.spec.pipeline,
                    reason = %reason,
                    "python worker did not start; retrying in {delay:?}"
                );
            }
        }
        self.changed.notify_all();
    }

    /// The memory sampler (one thread per pool with `max_memory`, W9): once a second, every
    /// live child over the limit is killed for memory. A free one is a kill under no function
    /// (`function=""`) and a restart; a busy one fails its call ([`Kill::Memory`]).
    pub fn sample(self: &Arc<Self>) {
        let Some(max) = self.settings.max_memory else {
            return;
        };
        let mut next = Instant::now() + SAMPLE_EVERY;
        loop {
            let mut state = lock(&self.state);
            loop {
                if state.stopped {
                    return;
                }
                let now = Instant::now();
                if now >= next {
                    break;
                }
                state = self
                    .changed
                    .wait_timeout(state, next - now)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
            next += SAMPLE_EVERY;
            let mut children: Vec<(u64, u32)> =
                state.idle.iter().map(|s| (s.id, s.child.pid())).collect();
            children.extend(state.busy.iter().map(|(id, (pid, _))| (*id, *pid)));
            drop(state);
            // Read without the lock (`ps` on macOS takes a few milliseconds).
            let over: Vec<(u64, u64)> = children
                .into_iter()
                .filter_map(|(id, pid)| {
                    let rss = super::supervisor::resident_memory(pid)?;
                    (rss > max).then_some((id, rss))
                })
                .collect();
            if over.is_empty() {
                continue;
            }
            let mut state = lock(&self.state);
            let mut idle = Vec::new();
            for (id, rss) in over {
                tracing::warn!(
                    pipeline = %self.spec.pipeline,
                    resident = rss,
                    max_memory = max,
                    "python worker is over max_memory"
                );
                if let Some(i) = state.idle.iter().position(|s| s.id == id) {
                    idle.push(state.idle.swap_remove(i));
                } else if let Some((_, killer)) = state.busy.get(&id) {
                    killer.kill(Kill::Memory);
                }
            }
            drop(state);
            for slot in idle {
                Lease {
                    pool: self,
                    slot: Some(slot),
                }
                .died(Kill::Memory, "");
            }
        }
    }
}

/// A free child for a caller: `fresh`, one that served no call; otherwise a used one first, and
/// a fresh one only while no caller waits for a fresh one.
fn pick(state: &State, fresh: bool) -> Option<usize> {
    let served = |i: &usize| state.idle[*i].child.calls_served();
    let free = 0..state.idle.len();
    match fresh {
        true => free.clone().find(|i| served(i) == 0),
        false => free
            .clone()
            .find(|i| served(i) > 0)
            .or_else(|| free.clone().next().filter(|_| state.fresh_waiting == 0)),
    }
}

/// Stops `child` (PL3: its socket closes, then SIGKILL after 5 s) on a thread of its own; if
/// none can be started, it is killed at once.
fn stop_in_background(child: ChildProc) {
    let child = Arc::new(Mutex::new(Some(child)));
    let theirs = Arc::clone(&child);
    let spawned = std::thread::Builder::new()
        .name("walle-python-pool-stop".to_owned())
        .spawn(move || {
            if let Some(child) = theirs.lock().unwrap_or_else(PoisonError::into_inner).take() {
                child.stop();
            }
        });
    if spawned.is_err() {
        // Dropped: killed and reaped.
        drop(child.lock().unwrap_or_else(PoisonError::into_inner).take());
    }
}
