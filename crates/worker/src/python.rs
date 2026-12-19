//! The Python step (T5 step 5): a batch's built-in outputs through the pipeline's functions, on
//! a blocking thread, with a timeout per call (P7, ruling R2).
//!
//! One `spawn_blocking` job per batch takes the inputs in order and, for each, chains the
//! functions in list order (R3): each function gets the previous one's outputs, and what is
//! left of one input is that input's outputs (one unit, T6). The job reports each call as it
//! starts and ends, so the partition waits for a call at most its function's timeout. Past it the
//! partition stops waiting: it tells the job to make no further call, never uses the abandoned
//! call's result (the job's later messages go nowhere), and counts the call as stuck until the
//! job's thread returns. Only inputs the job finished before the abandoned call have a result.
//!
//! With a batch function in the list, the job runs function by function instead: each function
//! takes every input's current changes, a batch function in one call per table and schema shape
//! ([`walle_core::batch_groups`]: the version and the exact column list, since a per-change
//! function's output or an `undeclared: pass` change may carry a derived schema under the same
//! version), and the results are sent once every function ran, so an abandoned call leaves no
//! input with a result (a whole-batch timeout, R34). A batch call that raises is bisected (R27)
//! depth first, left half first (R34): the left half is called, and bisected again while it
//! raises, before the right half is touched, so a change that still raises alone fails (stage
//! `python`), and the rest deliver. Every bisection call has the function's timeout. After
//! [`BISECT_BUDGET`] bisection calls, the changes not yet isolated fail retryably; depth first,
//! the budget always resolves a prefix of the call's changes (at least its first change for up
//! to 2^63 changes).
//!
//! The run reports each call's time and outputs per input (a batch call's time split evenly over
//! its changes' inputs), so the partition records only those of the inputs it delivers.
//!
//! A call killed under its function (a [`PythonError::kill`], from a step that runs calls in
//! worker processes, plan 16e) is retried, never failed (W4): a per-change call's input is a
//! retryable failure and the run goes on with the next input; a batch call killed by a crash or
//! the memory limit is bisected like a raise, a change killed alone being retryable; and a batch
//! call of more than one change killed past its timeout stops the run ([`Stopped::Killed`]),
//! which the partition handles as a whole-batch timeout (R34) with nothing stuck. When the step
//! kills its own calls on timeout ([`PythonStep::kills_on_timeout`]), the run waits for every
//! call however long it takes, and never abandons one or consults the stuck count.
//!
//! The stuck count is the pipeline's, shared by its partitions ([`Stuck`]). While it is at the
//! cap (`python_max_stuck_calls`), the partitions make no Python call: a job in flight stops
//! before its next call, and the partitions' ticks stop at the Python step and wait for a stuck
//! call to return.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, mpsc};
use walle_core::health::DegradedReasons;
use walle_core::{
    CallKind, Change, Declared, Kill, PythonError, PythonFunction, PythonOutput, PythonStep,
    RouteField, RouteKind, RouteValue, Undeclared,
};
use walle_transform::{Stage, TransformError};

use crate::recorder::StuckCalls;

/// The most calls one batch failure's bisection makes (R27); changes it has not isolated by then
/// fail retryably.
pub(crate) const BISECT_BUDGET: usize = 64;

/// The stuck-call ERROR is logged at most this often per pipeline.
const STUCK_ERROR_INTERVAL: Duration = Duration::from_secs(60);

thread_local! {
    /// Python jobs this thread started, for tests of the no-function fast path.
    static JOBS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many Python jobs (`spawn_blocking` calls) partitions running on this thread have started.
/// For tests: a pipeline without functions starts none.
#[cfg(feature = "testing")]
pub fn python_jobs_on_this_thread() -> u64 {
    JOBS.with(std::cell::Cell::get)
}

/// A pipeline's Python calls that were abandoned and have not returned yet.
pub(crate) struct Stuck {
    /// `calls.len()`, readable without the lock; written only under it.
    count: AtomicUsize,
    cap: usize,
    /// The stuck calls, oldest first: an id and the degraded reason naming its function.
    calls: Mutex<Vec<(u64, String)>>,
    next_id: AtomicUsize,
    notify: Notify,
    last_error: Mutex<Option<Instant>>,
}

impl Stuck {
    /// `cap`: the most stuck calls before the pipeline halts (at least 1).
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            count: AtomicUsize::new(0),
            cap: cap.max(1),
            calls: Mutex::new(Vec::new()),
            next_id: AtomicUsize::new(0),
            notify: Notify::new(),
            last_error: Mutex::new(None),
        }
    }

    /// Whether the pipeline is halted: as many calls are stuck as the cap allows.
    pub(crate) fn at_cap(&self) -> bool {
        self.count.load(Ordering::SeqCst) >= self.cap
    }

    /// Returns once the pipeline is below its cap.
    pub(crate) async fn below_cap(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.at_cap() {
                return;
            }
            notified.await;
        }
    }

    /// Whether the stuck-call ERROR is due (at most once per [`STUCK_ERROR_INTERVAL`]); if so,
    /// it counts as logged now.
    pub(crate) fn error_due(&self) -> bool {
        let mut last = self
            .last_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let due = last.is_none_or(|t| t.elapsed() >= STUCK_ERROR_INTERVAL);
        if due {
            *last = Some(Instant::now());
        }
        due
    }

    fn calls(&self) -> MutexGuard<'_, Vec<(u64, String)>> {
        self.calls.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One more stuck call of `function`: the count, the reason and the gauge change together.
    fn add(&self, function: &PythonFunction, gauge: &StuckCalls) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst) as u64;
        let mut calls = self.calls();
        calls.push((
            id,
            format!(
                "python function {} is stuck (call abandoned after {:?})",
                function.name, function.timeout
            ),
        ));
        self.count.store(calls.len(), Ordering::SeqCst);
        gauge.record(calls.len());
        id
    }

    /// Stuck call `id` returned: the count, the reason and the gauge change together.
    fn remove(&self, id: u64, gauge: &StuckCalls) {
        {
            let mut calls = self.calls();
            calls.retain(|(c, _)| *c != id);
            self.count.store(calls.len(), Ordering::SeqCst);
            gauge.record(calls.len());
        }
        self.notify.notify_waiters();
    }
}

/// What the worker shows of its pipeline's Python step: the stuck calls and the degraded
/// reasons. Cloned from [`Worker::python_status`](crate::Worker::python_status); the worker also
/// reports it as its readiness component's `degraded` (see
/// [`Worker::with_readiness`](crate::Worker::with_readiness)).
#[derive(Clone)]
pub struct PythonStatus {
    pub(crate) stuck: Arc<Stuck>,
    pub(crate) step: Option<Arc<dyn PythonStep>>,
}

impl PythonStatus {
    /// Abandoned calls whose thread has not returned yet.
    pub fn stuck_calls(&self) -> usize {
        self.stuck.count.load(Ordering::SeqCst)
    }

    /// "python function <f> is stuck (call abandoned after <timeout>)", naming the most recent
    /// call still stuck; `None` when none is.
    pub fn degraded_reason(&self) -> Option<String> {
        self.stuck.calls().last().map(|(_, reason)| reason.clone())
    }

    /// Every reason the pipeline's Python step works degraded now: the stuck call's
    /// ([`Self::degraded_reason`], R2), then the step's own ([`PythonStep::degraded_reasons`]: a
    /// function loaded unchecked, or failing its type check after a schema change, P5 and P6).
    pub fn degraded_reasons(&self) -> Vec<String> {
        let mut reasons: Vec<String> = self.degraded_reason().into_iter().collect();
        if let Some(step) = &self.step {
            reasons.extend(step.degraded_reasons());
        }
        reasons
    }
}

impl DegradedReasons for PythonStatus {
    fn degraded_reasons(&self) -> Vec<String> {
        PythonStatus::degraded_reasons(self)
    }
}

/// What one input became.
pub(crate) enum Chained {
    /// Its outputs after every function (route fields the functions set in `route`); none when
    /// a function filtered it.
    Outputs(Vec<Change>),
    /// A function failed it (stage `python`).
    Failed(TransformError),
    /// A retryable failure, as for a timeout: a call of this input was killed under its
    /// function (W4), or a batch call kept raising and the bisection ran out of calls before it
    /// isolated this input's change (R27).
    Retry(String),
}

/// A batch's run through the functions.
pub(crate) struct Ran {
    /// Per input, in order; only a prefix of the inputs when the run stopped early.
    pub(crate) results: Vec<Chained>,
    /// Per input, per function: the time its calls took for that input and the outputs they
    /// returned for it.
    pub(crate) stats: Vec<Vec<(Duration, u64)>>,
    /// Whether the job ran function by function (a batch function in the list): an abandoned
    /// call then leaves no input with a result, whichever input it was on.
    pub(crate) whole: bool,
    /// How the run stopped early, if it did.
    pub(crate) stopped: Option<Stopped>,
    /// The function of each call of one change the step killed past its timeout (plan 16e):
    /// retried, not stopping the run, but still a timeout (`walle.python.timeouts`).
    pub(crate) timeouts: Vec<usize>,
}

/// Why a run has results for only a prefix of its inputs.
pub(crate) enum Stopped {
    /// A call of this function was abandoned past its timeout; the input after the last result
    /// was in it.
    Abandoned(usize),
    /// A batch call of this function, of more than one change, was killed past its timeout by
    /// the step itself ([`Kill::Timeout`]): nothing is stuck, and no input has a result (the run
    /// was function by function).
    Killed(usize),
    /// The pipeline's stuck calls reached the cap: the input after the last result was never
    /// called.
    AtCap,
    /// The job ended without its results (it panicked): the input after the last result is
    /// unknown.
    Panicked,
}

enum Event {
    /// A call of the function starts.
    Calling(usize),
    /// The call returned: its inputs (one per change it took, so an input may repeat) with each
    /// change's outputs.
    Called {
        function: usize,
        elapsed: Duration,
        members: Vec<(usize, u64)>,
    },
    /// The next input is done.
    Input(Chained),
    /// The pipeline reached its cap: the job makes no further call.
    AtCap,
    /// A batch call of the function, of more than one change, was killed past its timeout: the
    /// job makes no further call.
    Killed(usize),
    /// A call of the function on one change was killed past its timeout: that change retries.
    TimedOut(usize),
}

/// Runs `inputs` (each the outputs of one input change, after the built-ins) through `step`'s
/// functions on one blocking thread. A call past its function's timeout is abandoned: `stuck`
/// counts it until the thread returns, and `gauge` shows the count. Unless the step kills its
/// own calls on timeout: then the run waits for each call and never touches `stuck`.
pub(crate) async fn run(
    step: &Arc<dyn PythonStep>,
    inputs: Vec<Vec<Change>>,
    route_fields: &'static [RouteField],
    stuck: &Arc<Stuck>,
    gauge: &StuckCalls,
) -> Ran {
    let functions = step.functions();
    let kills = step.kills_on_timeout();
    let n = inputs.len();
    let whole = functions
        .iter()
        .any(|f| matches!(f.kind, CallKind::Batch { .. }));
    let mut stats = vec![vec![(Duration::ZERO, 0); functions.len()]; n];
    let mut results = Vec::with_capacity(n);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let cancel = Arc::new(AtomicBool::new(false));
    JOBS.with(|jobs| jobs.set(jobs.get() + 1));
    let handle = {
        let step = Arc::clone(step);
        let cancel = Arc::clone(&cancel);
        let stuck = Arc::clone(stuck);
        tokio::task::spawn_blocking(move || {
            let job = Job {
                step: &*step,
                route_fields,
                tx: &tx,
                cancel: &cancel,
                stuck: (!kills).then_some(&*stuck),
            };
            if whole {
                let Some(results) = job.by_function(inputs) else {
                    return;
                };
                for chained in results {
                    if tx.send(Event::Input(chained)).is_err() {
                        return;
                    }
                }
                return;
            }
            for (i, changes) in inputs.into_iter().enumerate() {
                let Some(chained) = job.chain(i, changes) else {
                    return;
                };
                if tx.send(Event::Input(chained)).is_err() {
                    return;
                }
            }
        })
    };
    let mut calling = None;
    let mut at_cap = false;
    let mut killed = None;
    let mut timeouts = Vec::new();
    loop {
        // When the step kills its own calls past their timeout, a call is waited for as long as
        // it takes: it ends with a result or a `Kill::Timeout`.
        let event = match calling.filter(|_| !kills) {
            None => rx.recv().await,
            Some(f) => {
                let function: &PythonFunction = &functions[f];
                match tokio::time::timeout(function.timeout, rx.recv()).await {
                    Ok(event) => event,
                    Err(_) => {
                        abandon(handle, &cancel, function, stuck, gauge);
                        return Ran {
                            results,
                            stats,
                            whole,
                            stopped: Some(Stopped::Abandoned(f)),
                            timeouts,
                        };
                    }
                }
            }
        };
        match event {
            Some(Event::Calling(f)) => calling = Some(f),
            Some(Event::Called {
                function,
                elapsed,
                members,
            }) => {
                calling = None;
                // A batch call's time is shared evenly by the changes it took.
                let share = elapsed / u32::try_from(members.len().max(1)).unwrap_or(u32::MAX);
                for (input, outputs) in members {
                    stats[input][function].0 += share;
                    stats[input][function].1 += outputs;
                }
            }
            Some(Event::Input(chained)) => results.push(chained),
            Some(Event::AtCap) => at_cap = true,
            Some(Event::Killed(f)) => killed = Some(f),
            Some(Event::TimedOut(f)) => timeouts.push(f),
            None => break,
        }
    }
    let panicked = match handle.await {
        Ok(()) => false,
        Err(e) => {
            tracing::error!(error = %e, "the python step stopped unexpectedly");
            true
        }
    };
    let stopped = (results.len() < n).then_some(match killed {
        Some(f) if !panicked => Stopped::Killed(f),
        _ if at_cap && !panicked => Stopped::AtCap,
        _ => Stopped::Panicked,
    });
    Ran {
        results,
        stats,
        whole,
        stopped,
        timeouts,
    }
}

/// Stops waiting for the job's current call of `function`: no further call starts, and the call
/// is stuck until the job's thread returns (or panics).
fn abandon(
    handle: tokio::task::JoinHandle<()>,
    cancel: &AtomicBool,
    function: &PythonFunction,
    stuck: &Arc<Stuck>,
    gauge: &StuckCalls,
) {
    cancel.store(true, Ordering::SeqCst);
    let id = stuck.add(function, gauge);
    let stuck = Arc::clone(stuck);
    let gauge = gauge.clone();
    tokio::spawn(async move {
        // The thread returns once the stuck call does: the job makes no further call.
        let _ = handle.await;
        stuck.remove(id, &gauge);
    });
}

/// What a job's thread works with.
struct Job<'a> {
    step: &'a dyn PythonStep,
    route_fields: &'a [RouteField],
    tx: &'a mpsc::UnboundedSender<Event>,
    cancel: &'a AtomicBool,
    /// The pipeline's stuck calls; `None` when the step kills its own calls on timeout.
    stuck: Option<&'a Stuck>,
}

impl Job<'_> {
    /// One input through every function, in list order (R3). `None`: no further call may be
    /// made (abandoned, or the pipeline is at its cap), or nobody listens.
    fn chain(&self, input: usize, changes: Vec<Change>) -> Option<Chained> {
        let functions = self.step.functions();
        let mut current = changes;
        for (f, function) in functions.iter().enumerate() {
            current = match self.apply(f, function, input, current)? {
                Ok(next) => next,
                Err(failed) => return Some(failed),
            };
            if current.is_empty() {
                break;
            }
        }
        Some(Chained::Outputs(current))
    }

    /// Whether a call may start: not abandoned, the pipeline below its cap, someone listening.
    /// Reports the call's start.
    fn may_call(&self, f: usize) -> Option<()> {
        if self.cancel.load(Ordering::SeqCst) {
            return None;
        }
        if self.stuck.is_some_and(Stuck::at_cap) {
            let _ = self.tx.send(Event::AtCap);
            return None;
        }
        self.tx.send(Event::Calling(f)).ok()
    }

    /// What `function` does with a change it does not declare: `Ok(true)` passes it, `Ok(false)`
    /// drops it, `Err` fails its input (fail closed, R6).
    fn undeclared(function: &PythonFunction, change: &Change) -> Result<bool, Chained> {
        match function.undeclared {
            Some(Undeclared::Pass) => Ok(true),
            Some(Undeclared::Drop) => Ok(false),
            // Fail closed: a loaded function declares every op or says what to do.
            None => Err(Chained::Failed(failed(format!(
                "{}: does not handle {:?} changes of {}.{}",
                function.name, change.op, change.namespace, change.table
            )))),
        }
    }

    /// Input `input`'s current changes through per-change function `f`: its outputs, or the
    /// input's failure. `None`: no further call may be made.
    fn apply(
        &self,
        f: usize,
        function: &PythonFunction,
        input: usize,
        current: Vec<Change>,
    ) -> Option<Result<Vec<Change>, Chained>> {
        let mut next = Vec::with_capacity(current.len());
        for change in current {
            match self.step.declares(f, &change) {
                Declared::NotItsTable => next.push(change),
                Declared::Undeclared => match Self::undeclared(function, &change) {
                    Ok(true) => next.push(change),
                    Ok(false) => {}
                    Err(failed) => return Some(Err(failed)),
                },
                Declared::Yes => {
                    self.may_call(f)?;
                    let started = Instant::now();
                    let result = self.step.call(f, &change, self.route_fields);
                    let outputs = result.as_ref().map_or(0, Vec::len) as u64;
                    self.tx
                        .send(Event::Called {
                            function: f,
                            elapsed: started.elapsed(),
                            members: vec![(input, outputs)],
                        })
                        .ok()?;
                    match result {
                        Ok(outputs) => {
                            for output in outputs {
                                match fold(output, &change, function, self.route_fields) {
                                    Ok(change) => next.push(change),
                                    Err(error) => return Some(Err(Chained::Failed(error))),
                                }
                            }
                        }
                        // Killed under the function: not the change's fault (W4).
                        Err(error) if error.kill.is_some() => {
                            self.timed_out(f, &error);
                            return Some(Err(Chained::Retry(error.message)));
                        }
                        Err(error) => return Some(Err(Chained::Failed(failed(error.message)))),
                    }
                }
            }
        }
        Some(Ok(next))
    }

    /// Every input through every function, function by function (a pipeline with a batch
    /// function). `None`: no further call may be made, or nobody listens.
    fn by_function(&self, inputs: Vec<Vec<Change>>) -> Option<Vec<Chained>> {
        let mut states: Vec<Result<Vec<Change>, Chained>> = inputs.into_iter().map(Ok).collect();
        for (f, function) in self.step.functions().iter().enumerate() {
            match function.kind {
                CallKind::Change => {
                    for (i, state) in states.iter_mut().enumerate() {
                        let Ok(current) = state else { continue };
                        if current.is_empty() {
                            continue;
                        }
                        *state = self.apply(f, function, i, std::mem::take(current))?;
                    }
                }
                CallKind::Batch { .. } => self.batch(f, function, &mut states)?,
            }
        }
        Some(
            states
                .into_iter()
                .map(|s| match s {
                    Ok(changes) => Chained::Outputs(changes),
                    Err(chained) => chained,
                })
                .collect(),
        )
    }

    /// Batch function `f` over every input still going: one call per table and schema shape
    /// ([`walle_core::batch_groups`]) of the changes it declares, bisected when it raises (R27).
    fn batch(
        &self,
        f: usize,
        function: &PythonFunction,
        states: &mut [Result<Vec<Change>, Chained>],
    ) -> Option<()> {
        // Per input, per change: what it became (`None` while it waits for its call).
        let mut slots: Vec<Vec<Option<Vec<Change>>>> = Vec::with_capacity(states.len());
        let mut verdicts: Vec<Option<Chained>> = (0..states.len()).map(|_| None).collect();
        // The changes it takes, with their input and slot, grouped below.
        let mut members: Vec<Member> = Vec::new();
        for (i, state) in states.iter_mut().enumerate() {
            let mut input = Vec::new();
            if let Ok(current) = state {
                // An input that an undeclared op fails (R6) sends nothing to the call.
                let failed = current.iter().find_map(|c| match self.step.declares(f, c) {
                    Declared::Undeclared => Self::undeclared(function, c).err(),
                    _ => None,
                });
                if let Some(failed) = failed {
                    *state = Err(failed);
                    slots.push(input);
                    continue;
                }
                for (pos, change) in std::mem::take(current).into_iter().enumerate() {
                    match self.step.declares(f, &change) {
                        Declared::NotItsTable => input.push(Some(vec![change])),
                        Declared::Undeclared => match Self::undeclared(function, &change) {
                            Ok(true) => input.push(Some(vec![change])),
                            Ok(false) | Err(_) => input.push(Some(Vec::new())),
                        },
                        Declared::Yes => {
                            input.push(None);
                            members.push((i, pos, change));
                        }
                    }
                }
            }
            slots.push(input);
        }
        let groups = walle_core::batch_groups(members.iter().map(|(_, _, c)| c));
        let mut members: Vec<Option<Member>> = members.into_iter().map(Some).collect();
        for indexes in groups {
            let group: Vec<Member> = indexes
                .into_iter()
                .map(|m| members[m].take().expect("in one group"))
                .collect();
            let changes: Vec<Change> = group.iter().map(|(_, _, c)| c.clone()).collect();
            let owners: Vec<usize> = group.iter().map(|(i, _, _)| *i).collect();
            let mut outcomes: Vec<Option<Outcome>> = (0..changes.len()).map(|_| None).collect();
            self.resolve(f, function, &changes, &owners, &mut outcomes)?;
            for ((i, pos, change), outcome) in group.into_iter().zip(outcomes) {
                let verdict = &mut verdicts[i];
                match outcome.expect("every change resolved") {
                    Outcome::Outputs(outputs) => {
                        let mut next = Vec::with_capacity(outputs.len());
                        for output in outputs {
                            match fold(output, &change, function, self.route_fields) {
                                Ok(change) => next.push(change),
                                Err(error) => {
                                    set_verdict(verdict, Chained::Failed(error));
                                }
                            }
                        }
                        slots[i][pos] = Some(next);
                    }
                    Outcome::Failed(message) => {
                        set_verdict(verdict, Chained::Failed(failed(message)));
                        slots[i][pos] = Some(Vec::new());
                    }
                    Outcome::Retry(message) => {
                        set_verdict(verdict, Chained::Retry(message));
                        slots[i][pos] = Some(Vec::new());
                    }
                }
            }
        }
        for ((state, input), verdict) in states.iter_mut().zip(slots).zip(verdicts) {
            if state.is_err() {
                continue;
            }
            *state = match verdict {
                Some(chained) => Err(chained),
                None => Ok(input.into_iter().flatten().flatten().collect()),
            };
        }
        Some(())
    }

    /// One batch call of function `f` (`owners`: each change's input). `None`: no further call
    /// may be made.
    fn call_batch(&self, f: usize, changes: &[Change], owners: &[usize]) -> Option<BatchResult> {
        self.may_call(f)?;
        let started = Instant::now();
        // A result count that does not match is row data gone wrong: bisected like a raise.
        let result = self
            .step
            .call_batch(f, changes, self.route_fields)
            .and_then(|results| match results.len() == changes.len() {
                true => Ok(results),
                false => Err(PythonError::failed(format!(
                    "{}: the batch call returned {} results for {} changes",
                    self.step.functions()[f].name,
                    results.len(),
                    changes.len()
                ))),
            });
        let members = owners
            .iter()
            .enumerate()
            .map(|(c, &input)| {
                let outputs = result.as_ref().map_or(0, |per_change| {
                    per_change[c].as_ref().map_or(0, Vec::len) as u64
                });
                (input, outputs)
            })
            .collect();
        self.tx
            .send(Event::Called {
                function: f,
                elapsed: started.elapsed(),
                members,
            })
            .ok()?;
        Some(result)
    }

    /// `changes` (`owners`: each one's input) through batch function `f`, bisecting when the
    /// call raises or its worker crashes or runs out of memory (R27, W4). `None`: no further
    /// call may be made, or a call of more than one change was killed past its timeout.
    fn resolve(
        &self,
        f: usize,
        function: &PythonFunction,
        changes: &[Change],
        owners: &[usize],
        outcomes: &mut [Option<Outcome>],
    ) -> Option<()> {
        match self.call_batch(f, changes, owners)? {
            Ok(results) => assign(results, outcomes),
            Err(error) if killed_past_timeout(&error, changes.len()) => return self.killed(f),
            Err(error) if changes.len() == 1 => {
                self.timed_out(f, &error);
                outcomes[0] = Some(alone(error));
            }
            Err(_) => {
                let mut budget = BISECT_BUDGET;
                self.bisect(f, function, changes, owners, outcomes, &mut budget)?;
            }
        }
        Some(())
    }

    /// A failing call's `changes` in two halves, depth first and left half first (R34): the
    /// left half is called, and bisected again while it raises, before the right half is
    /// called, within `budget` calls; past it, the changes left fail retryably. So the changes
    /// the budget resolves are always a prefix of `changes`.
    fn bisect(
        &self,
        f: usize,
        function: &PythonFunction,
        changes: &[Change],
        owners: &[usize],
        outcomes: &mut [Option<Outcome>],
        budget: &mut usize,
    ) -> Option<()> {
        let mid = changes.len() / 2;
        let (left, right) = outcomes.split_at_mut(mid);
        let halves = [
            (&changes[..mid], &owners[..mid], left),
            (&changes[mid..], &owners[mid..], right),
        ];
        for (part, owners, outcomes) in halves {
            if *budget == 0 {
                for outcome in outcomes.iter_mut() {
                    *outcome = Some(Outcome::Retry(format!(
                        "{}: the batch call kept raising, and {BISECT_BUDGET} calls did not \
                         isolate the failing changes",
                        function.name
                    )));
                }
                continue;
            }
            *budget -= 1;
            match self.call_batch(f, part, owners)? {
                Ok(results) => assign(results, outcomes),
                Err(error) if killed_past_timeout(&error, part.len()) => return self.killed(f),
                Err(error) if part.len() == 1 => {
                    self.timed_out(f, &error);
                    outcomes[0] = Some(alone(error));
                }
                Err(_) => self.bisect(f, function, part, owners, outcomes, budget)?,
            }
        }
        Some(())
    }

    /// A call of function `f` on one change failed with `error`: a kill past its timeout is
    /// reported, to be counted in `walle.python.timeouts` (plan 16e).
    fn timed_out(&self, f: usize, error: &PythonError) {
        if error.kill == Some(Kill::Timeout) {
            let _ = self.tx.send(Event::TimedOut(f));
        }
    }

    /// A batch call of function `f`, of more than one change, was killed past its timeout: the
    /// run stops ([`Stopped::Killed`]). Always `None`: no further call is made.
    fn killed(&self, f: usize) -> Option<()> {
        let _ = self.tx.send(Event::Killed(f));
        None
    }
}

/// Whether a batch call's error stops the run: killed past its timeout, with more than one change
/// in the call. One change killed past its timeout is that change's own retry (plan 16e).
fn killed_past_timeout(error: &PythonError, changes: usize) -> bool {
    error.kill == Some(Kill::Timeout) && changes > 1
}

/// What a change that failed alone in a batch call became: retryable if its call was killed
/// under the function (W4), failed otherwise.
fn alone(error: PythonError) -> Outcome {
    match error.kill {
        Some(_) => Outcome::Retry(error.message),
        None => Outcome::Failed(error.message),
    }
}

/// A change in a batch call's group: its input, its position there, and the change.
type Member = (usize, usize, Change);

/// What a batch call returns.
type BatchResult = Result<Vec<Result<Vec<PythonOutput>, PythonError>>, PythonError>;

/// What one change of a batch call became.
enum Outcome {
    Outputs(Vec<PythonOutput>),
    Failed(String),
    Retry(String),
}

/// A successful batch call's per-change results (one per change) into `outcomes`.
fn assign(results: Vec<Result<Vec<PythonOutput>, PythonError>>, outcomes: &mut [Option<Outcome>]) {
    for (outcome, result) in outcomes.iter_mut().zip(results) {
        *outcome = Some(match result {
            Ok(outputs) => Outcome::Outputs(outputs),
            Err(error) => alone(error),
        });
    }
}

/// An input's verdict: a failure wins over a retry (retrying cannot help it).
fn set_verdict(verdict: &mut Option<Chained>, new: Chained) {
    match (verdict.as_ref(), &new) {
        (None, _) | (Some(Chained::Retry(_)), Chained::Failed(_)) => *verdict = Some(new),
        _ => {}
    }
}

/// `output`'s change, carrying the route of `input` (set by an earlier function of the chain)
/// with the fields `output` set over it, and its record key as the `key` route field (T3).
fn fold(
    output: PythonOutput,
    input: &Change,
    function: &PythonFunction,
    route_fields: &[RouteField],
) -> Result<Change, TransformError> {
    let PythonOutput {
        mut change,
        route,
        key,
    } = output;
    if key.is_some()
        && !route_fields
            .iter()
            .any(|f| f.name == "key" && f.kind == RouteKind::Text)
    {
        return Err(failed(format!(
            "{}: key is set, but the sink has no record key",
            function.name
        )));
    }
    change.route = if route.is_none() && key.is_none() {
        input.route.clone()
    } else {
        let mut merged = input.route.as_deref().cloned().unwrap_or_default();
        if let Some(route) = route {
            merged.0.extend(route.0);
        }
        if let Some(key) = key {
            merged.0.insert("key".into(), RouteValue::Text(key));
        }
        Some(Arc::new(merged))
    };
    Ok(change)
}

fn failed(message: String) -> TransformError {
    TransformError {
        stage: Stage::Python,
        message,
    }
}
