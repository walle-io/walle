//! [`PoolStep`]: a pipeline's Python functions as walle-core's [`PythonStep`], run by a pool of
//! `walle python-worker` children (plan 16e W4 to W9, W12). The parent keeps the type checks
//! ([`Checks`]) and runs no user Python (W5); each call goes to a free child
//! (`children`).
//!
//! A call waits for a free child (not charged to its timeout, W6), sends the schemas and route
//! fields the child has not seen and any re-check it missed, then the request, with the
//! function's timeout from then on: past it the child is killed ([`Kill::Timeout`]). A child
//! that dies under a call (a crash, or the memory sampler) fails the call with its
//! [`PythonError::kill`], which the worker retries; the third kill of the same change, counted
//! only on calls of that change alone, fails it as poisoned (`kills`, W4). The outputs
//! are rebuilt as the in-process step gives them: the input's schema `Arc` unless the function
//! changed the columns, the route, `enriched` and the output index.

use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::Duration;

use walle_core::schema::TableSchema;
use walle_core::{
    Change, Declared, Kill, PythonError, PythonFunction, PythonOutput, PythonStep, RouteField,
};
use walle_telemetry::PoolMetrics;

use super::children::{Pool, Settings};
use super::kills::{self, Key, Kills, Verdict};
use super::supervisor::ChildSpec;
use super::wire::{FromChild, ToChild, WireCallError, WireChange, WireOut, WireRouteField};
use crate::checks::Checks;
use crate::step::{batch_schema, python_error};

/// The most derived output schemas the parent keeps per function, to give outputs of one column
/// set one `Arc` as the in-process step does; past it the cache starts over.
const MAX_DERIVED: usize = 1024;

/// How a pipeline's pool runs.
#[derive(Clone)]
pub struct PoolOptions {
    /// Its most children (`pool.size`, 1 to 64).
    pub size: usize,
    /// A child over this resident memory, in bytes, is killed (`pool.max_memory`).
    pub max_memory: Option<u64>,
    /// A dry run's pool (W11): one child, started by the first call and stopped after this
    /// long without one; `hold` is ignored.
    pub lazy_idle: Option<Duration>,
    /// The pool's metrics (W12); `None` records nothing (a dry run's or `walle dev`'s pool).
    pub metrics: Option<PoolMetrics>,
}

/// A pipeline's Python functions in a process pool (walle-core's [`PythonStep`]).
pub struct PoolStep {
    checks: Arc<Checks>,
    pool: Arc<Pool>,
    kills: Mutex<Kills>,
    /// Per function, the derived output schemas seen ([`MAX_DERIVED`]).
    derived: Vec<Mutex<Vec<Arc<TableSchema>>>>,
    /// Wakes the check thread: a table showed a new schema version.
    wake: mpsc::Sender<()>,
}

impl PoolStep {
    /// A pool of `checks`' functions, started as `spec` says (its `load` is replaced at each
    /// start by the newest [`Checks::load_spec`]). It starts no child: `hold` (or a dry run's
    /// first call) does. Starts the pool's supervisor, memory sampler (with `max_memory`) and
    /// check threads.
    pub fn new(checks: Checks, spec: ChildSpec, options: PoolOptions) -> PoolStep {
        let checks = Arc::new(checks);
        let functions = checks.functions().len();
        let pool = Arc::new(Pool::new(
            Arc::clone(&checks),
            spec,
            Settings {
                size: if options.lazy_idle.is_some() {
                    1
                } else {
                    options.size.max(1)
                },
                max_memory: options.max_memory,
                lazy_idle: options.lazy_idle,
                metrics: options.metrics,
            },
        ));
        let supervisor = Arc::clone(&pool);
        spawn("walle-python-pool", move || supervisor.supervise());
        if options.max_memory.is_some() {
            let sampler = Arc::clone(&pool);
            spawn("walle-python-pool-memory", move || sampler.sample());
        }
        let (wake, woken) = mpsc::channel::<()>();
        let (thread_checks, thread_pool) = (Arc::clone(&checks), Arc::clone(&pool));
        spawn("walle-python-check", move || {
            while woken.recv().is_ok() {
                // Coalesce: one re-check covers every version seen so far.
                while woken.try_recv().is_ok() {}
                thread_checks.recheck(&|r| thread_pool.apply(r));
            }
        });
        PoolStep {
            checks,
            pool,
            kills: Mutex::new(Kills::default()),
            derived: (0..functions).map(|_| Mutex::new(Vec::new())).collect(),
            wake,
        }
    }

    /// The live children's pids: for tests.
    #[doc(hidden)]
    pub fn live_pids(&self) -> Vec<u32> {
        self.pool.pids()
    }

    fn name(&self, function: usize) -> &str {
        &self.checks.functions()[function].name
    }

    /// Sends `request` for function `function` on `changes` to a free child (a fresh one when
    /// `key`'s change needs one, W9), after the schemas, route fields and re-check it lacks.
    /// `Err`: the child was killed under the call, with whether it had served no call before;
    /// or the pool released the caller ([`Failure::Released`]).
    fn dispatch(
        &self,
        function: usize,
        changes: &[Change],
        route_fields: Option<&[RouteField]>,
        request: &ToChild,
        key: Option<&Key>,
    ) -> Result<FromChild, Failure> {
        let name = self.name(function);
        let timeout = self.checks.functions()[function].timeout;
        let fresh = key.is_some_and(|k| lock(&self.kills).needs_fresh(k));
        loop {
            let Ok(mut lease) = self.pool.acquire(fresh, true) else {
                // `hold(0)` (the worker stops) or the stop released it: no child served it.
                return Err(Failure::Released);
            };
            if let Err(kill) = self.prepare(lease.slot(), changes, route_fields) {
                // It died before the call: charged to no change; another child takes it.
                lease.died(kill, "");
                continue;
            }
            let served = lease.slot().child.calls_served();
            let answer = lease.slot().child.request(request, Some(timeout));
            return match answer {
                Ok(answer) if answers(request, &answer) => Ok(answer),
                Ok(other) => {
                    tracing::warn!(
                        pipeline = %self.pool.pipeline(),
                        function = %name,
                        "python worker answered a call with {other:?}"
                    );
                    lease.died(Kill::Crash, name);
                    Err(Failure::Killed(Kill::Crash, served == 0))
                }
                Err(kill) => {
                    lease.died(kill, name);
                    Err(Failure::Killed(kill, served == 0))
                }
            };
        }
    }

    /// What the child lacks for a call on `changes`: the latest re-check, their schemas and
    /// (a per-change call) `route_fields`.
    fn prepare(
        &self,
        slot: &mut super::children::Slot,
        changes: &[Change],
        route_fields: Option<&[RouteField]>,
    ) -> Result<(), Kill> {
        self.pool.catch_up(slot)?;
        for change in changes {
            let Some(schema) = &change.schema else {
                continue;
            };
            let triple = (
                schema.namespace.clone(),
                schema.table.clone(),
                schema.version,
            );
            if !slot.schemas.contains(&triple) {
                slot.child.send(&ToChild::Schema(Arc::clone(schema)))?;
                slot.schemas.insert(triple);
            }
        }
        if let Some(fields) = route_fields {
            let wire: Vec<WireRouteField> = fields.iter().map(WireRouteField::from).collect();
            if slot.route_fields.as_ref() != Some(&wire) {
                slot.child.send(&ToChild::RouteFields(wire.clone()))?;
                slot.route_fields = Some(wire);
            }
        }
        Ok(())
    }

    /// A single-change call's kill (`fresh`: the child had served no call): counted (W4, W9),
    /// and the change's error: retryable, or poisoned on its third counted kill.
    fn killed(&self, function: usize, key: &Key, kill: Kill, fresh: bool) -> PythonError {
        // A dry run keeps no kill counts (W11, R8): its kills are only retryable.
        if self.pool.lazy() {
            return self.kill_error(function, kill);
        }
        let verdict = lock(&self.kills).killed(key, kill, fresh);
        match verdict {
            Verdict::Poisoned => PythonError::failed(format!(
                "function {} killed its worker {} times (last: {})",
                self.name(function),
                kills::POISON_AT,
                kill.as_str()
            )),
            Verdict::Retry => self.kill_error(function, kill),
        }
    }

    /// The retryable error of a call whose child was killed for `kill`.
    fn kill_error(&self, function: usize, kill: Kill) -> PythonError {
        let f = &self.checks.functions()[function];
        let message = match kill {
            Kill::Timeout => format!(
                "{}: timed out after {:?}; its python worker was killed",
                f.name, f.timeout
            ),
            Kill::Crash => format!("{}: its python worker crashed", f.name),
            Kill::Memory => format!(
                "{}: its python worker went over max_memory and was killed",
                f.name
            ),
        };
        PythonError::killed(kill, message)
    }

    fn call_error(&self, function: usize, e: WireCallError) -> PythonError {
        python_error(self.checks.pipeline(), self.name(function), e.into())
    }

    /// `out`, an output of a call on `input` framed with `frame` (its own schema for a
    /// per-change call, the first change's for a batch call), as the in-process step gives it:
    /// the frame's schema `Arc`, or the function's one `Arc` for a derived column set.
    fn output(
        &self,
        function: usize,
        out: WireOut,
        input: &Change,
        frame: Option<&Arc<TableSchema>>,
    ) -> PythonOutput {
        let derived = out.derived.as_ref().map(|d| self.shared(function, d));
        let mut output = WireOut {
            derived: None,
            ..out
        }
        .into_output(input);
        output.change.schema = derived.or_else(|| frame.cloned());
        output
    }

    /// The function's `Arc` of the derived schema `schema`.
    fn shared(&self, function: usize, schema: &Arc<TableSchema>) -> Arc<TableSchema> {
        let mut seen = self.derived[function]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(known) = seen.iter().find(|s| ***s == **schema) {
            return Arc::clone(known);
        }
        if seen.len() >= MAX_DERIVED {
            seen.clear();
        }
        seen.push(Arc::clone(schema));
        Arc::clone(schema)
    }
}

impl Drop for PoolStep {
    /// Stops the pool: its supervisor stops every child.
    fn drop(&mut self) {
        self.pool.stop();
    }
}

/// Starts a thread of the pool; it cannot work without it.
fn spawn(name: &str, f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(f)
        .unwrap_or_else(|e| panic!("cannot start the {name} thread: {e}"));
}

fn lock(kills: &Mutex<Kills>) -> std::sync::MutexGuard<'_, Kills> {
    kills.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Why a dispatched call has no answer.
enum Failure {
    /// The child was killed under the call; whether it had served no call before (W9).
    Killed(Kill, bool),
    /// The pool released the waiting caller (`hold(0)` or the stop, R7).
    Released,
}

/// The error of a call the pool released before any child took it (R7): retryable, and never
/// a kill of the change (not counted, not in the kill metrics).
fn released() -> PythonError {
    PythonError::killed(Kill::Crash, "python pool stopped")
}

/// Whether `answer` is the answer to `request`.
fn answers(request: &ToChild, answer: &FromChild) -> bool {
    matches!(
        (request, answer),
        (ToChild::Call { .. }, FromChild::Outputs(_))
            | (ToChild::CallBatch { .. }, FromChild::BatchOutputs(_))
    )
}

impl PythonStep for PoolStep {
    fn functions(&self) -> &[PythonFunction] {
        self.checks.functions()
    }

    fn declares(&self, function: usize, change: &Change) -> Declared {
        self.checks.declares(function, change, || {
            // The check thread runs it; it is gone only when the step is.
            let _ = self.wake.send(());
        })
    }

    fn degraded_reasons(&self) -> Vec<String> {
        let mut reasons = self.checks.degraded_reasons();
        reasons.extend(self.pool.degraded_reason());
        reasons
    }

    fn kills_on_timeout(&self) -> bool {
        true
    }

    fn hold(&self, partitions: usize) {
        self.pool.hold(partitions);
    }

    fn call(
        &self,
        function: usize,
        change: &Change,
        route_fields: &[RouteField],
    ) -> Result<Vec<PythonOutput>, PythonError> {
        let name = self.name(function);
        if change.schema.is_none() {
            return Err(PythonError::failed(format!(
                "{name}: the change has no resolved schema"
            )));
        }
        let key = kills::key(function, change);
        let request = ToChild::Call {
            function,
            change: WireChange::of(change),
        };
        let answer = self.dispatch(
            function,
            std::slice::from_ref(change),
            Some(route_fields),
            &request,
            Some(&key),
        );
        let outputs = match answer {
            Ok(FromChild::Outputs(outputs)) => outputs,
            Ok(_) => unreachable!("checked by dispatch"),
            Err(Failure::Released) => return Err(released()),
            Err(Failure::Killed(kill, fresh)) => {
                return Err(self.killed(function, &key, kill, fresh));
            }
        };
        lock(&self.kills).complete(&key);
        let frame = change.schema.as_ref();
        outputs
            .map(|outs| {
                outs.into_iter()
                    .map(|o| self.output(function, o, change, frame))
                    .collect()
            })
            .map_err(|e| self.call_error(function, e))
    }

    fn call_batch(
        &self,
        function: usize,
        changes: &[Change],
        _route_fields: &[RouteField],
    ) -> Result<Vec<Result<Vec<PythonOutput>, PythonError>>, PythonError> {
        let Some(frame) = batch_schema(self.name(function), changes)? else {
            return Ok(Vec::new());
        };
        // Only a call of one change counts toward its kills (W4).
        let key = match changes {
            [change] => Some(kills::key(function, change)),
            _ => None,
        };
        let request = ToChild::CallBatch {
            function,
            changes: changes.iter().map(WireChange::of).collect(),
        };
        let answer = self.dispatch(function, changes, None, &request, key.as_ref());
        let results = match answer {
            Ok(FromChild::BatchOutputs(results)) => results,
            Ok(_) => unreachable!("checked by dispatch"),
            Err(Failure::Released) => return Err(released()),
            Err(Failure::Killed(kill, fresh)) => {
                return Err(match &key {
                    Some(key) => self.killed(function, key, kill, fresh),
                    None => self.kill_error(function, kill),
                });
            }
        };
        if let Some(key) = &key {
            lock(&self.kills).complete(key);
        }
        let results = results.map_err(|e| self.call_error(function, e))?;
        // One result per change (a count that differs is the worker's to refuse).
        Ok(results
            .into_iter()
            .zip(changes)
            .map(|(r, change)| {
                r.map(|outs| {
                    outs.into_iter()
                        .map(|o| self.output(function, o, change, Some(frame)))
                        .collect()
                })
                .map_err(|e| self.call_error(function, e))
            })
            .collect())
    }
}
