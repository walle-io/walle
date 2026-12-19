//! The worker's transform stages on a list of changes, delivering nothing: the dry run of the
//! developer loop (plan 16d, D5 to D7).
//!
//! A [`Chain`] runs each change through the worker's own code for each stage, in the worker's
//! order (D6): [`Runner`] selection and filter, the enrichment lookup grouping
//! ([`enrich_changes`], shared with the worker), the built-ins, the Python step
//! ([`python::run`]) and [`Runner::route`]. It writes nothing: no log, parking, offsets or sink,
//! and none of the pipeline's metrics (D11). A retryable outcome (a failed lookup, a Python
//! timeout, a call killed under its function, the R27 bisection budget) is
//! [`TrialOutcome::WouldRetry`], never retried.
//!
//! Python calls count against the chain's own stuck-call budget ([`Chain::busy_stuck`]), shown
//! as `walle.devloop.stuck_calls`, never against a live pipeline's (D5).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use futures::future::BoxFuture;
use opentelemetry::metrics::Meter;
use walle_core::{Change, EnrichError, EnrichErrorKind, Enricher, Op, PythonStep, RouteField};
use walle_transform::{
    Built, FilterReason, Outputs, Routing, Runner, Stage, Transform, TransformError, Verdict,
};

use crate::partition::{Lookup, Staged, enrich_changes};
use crate::python::{self, Chained, Stopped, Stuck};
use crate::recorder::StuckCalls;

/// Why a change that never got a Python call would retry: the chain's stuck calls are at their
/// cap.
const BUSY: &str = "dry runs are busy (stuck calls)";

/// A pipeline's transform stages, for dry runs. See the [module docs](self).
pub struct Chain {
    transform: Arc<Transform>,
    enricher: Option<Arc<dyn Enricher>>,
    python: Option<Arc<dyn PythonStep>>,
    route_fields: &'static [RouteField],
    stuck: Arc<Stuck>,
    gauge: StuckCalls,
}

/// What a dry run made of one change.
#[derive(Debug)]
pub struct Trial {
    /// The change as step 5 (Python) receives it (D7): after enrichment and the built-ins, one
    /// per built-in output. Empty when it was filtered, failed or would retry before step 5.
    pub staged: Vec<Change>,
    pub outcome: TrialOutcome,
}

/// How a change would leave the transform.
// `Delivered` holds the outputs by value, as `Verdict::Deliver` does.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum TrialOutcome {
    /// Its outputs, routed, as the sink would receive them.
    Delivered(Outputs),
    Filtered(FilterReason),
    /// A stage failed it; a change whose schema is missing fails at [`Stage::Schema`].
    Failed(TransformError),
    /// A retryable failure the worker would retry: an enrichment lookup error (a timeout or
    /// connection error; an invalid query is `Failed` at stage `enrich`), a Python timeout
    /// or bisection budget, or the chain's stuck calls at their cap.
    WouldRetry(String),
}

impl From<Verdict> for TrialOutcome {
    fn from(verdict: Verdict) -> Self {
        match verdict {
            Verdict::Deliver(outputs) => Self::Delivered(outputs),
            Verdict::Filtered(reason) => Self::Filtered(reason),
            Verdict::Failed(error) => Self::Failed(error),
        }
    }
}

impl Chain {
    /// The chain of `pipeline`'s `transform`, `enricher` and `python`. `max_stuck_calls` bounds
    /// the chain's own stuck Python calls (0 counts as 1); their gauge,
    /// `walle.devloop.stuck_calls{pipeline}`, is built from `meter`.
    pub fn new(
        pipeline: &str,
        transform: Arc<Transform>,
        enricher: Option<Arc<dyn Enricher>>,
        python: Option<Arc<dyn PythonStep>>,
        route_fields: &'static [RouteField],
        max_stuck_calls: usize,
        meter: &Meter,
    ) -> Self {
        Self {
            transform,
            enricher,
            python,
            route_fields,
            stuck: Arc::new(Stuck::new(max_stuck_calls)),
            gauge: StuckCalls::devloop(meter, pipeline),
        }
    }

    /// True when the chain's stuck budget is at its cap (the API answers 503).
    pub fn busy_stuck(&self) -> bool {
        self.stuck.at_cap()
    }

    /// Each change through select, filter, enrichment, built-ins, Python and route: one
    /// [`Trial`] per change, in order.
    pub async fn try_changes(&self, changes: Vec<Change>) -> Vec<Trial> {
        let mut runner = self.transform.runner();
        let built = self.build(&mut runner, changes).await;
        let Some(step) = &self.python else {
            return built
                .into_iter()
                .map(|b| match b {
                    Err(outcome) => trial(Vec::new(), outcome),
                    Ok(built) => {
                        let staged = built.outputs.as_slice().to_vec();
                        trial(staged, runner.route(built).into())
                    }
                })
                .collect();
        };
        // Step 5: every built change's outputs, one input each.
        let mut routings: Vec<Result<Routing, TrialOutcome>> = Vec::with_capacity(built.len());
        let mut inputs = Vec::new();
        for b in built {
            routings.push(b.map(|Built { outputs, routing }| {
                inputs.push(outputs.into_iter().collect::<Vec<_>>());
                routing
            }));
        }
        let staged = inputs.clone();
        let mut results = self.python(step, inputs).await.into_iter();
        let mut staged = staged.into_iter();
        routings
            .into_iter()
            .map(|r| match r {
                Err(outcome) => trial(Vec::new(), outcome),
                Ok(routing) => {
                    let staged = staged.next().expect("one input per built change");
                    let outcome = match results.next().expect("one result per input") {
                        Chained::Outputs(changes) => match Outputs::from_changes(changes) {
                            None => TrialOutcome::Filtered(FilterReason::Python),
                            Some(outputs) => runner.route(Built { outputs, routing }).into(),
                        },
                        Chained::Failed(error) => TrialOutcome::Failed(error),
                        Chained::Retry(reason) => TrialOutcome::WouldRetry(reason),
                    };
                    trial(staged, outcome)
                }
            })
            .collect()
    }

    /// Each change through select, filter, enrichment and built-ins only: what step 5 receives
    /// (D8), every output of each change in order. A filtered change gives nothing; one that
    /// failed or would retry gives nothing either, and is listed in [`StagedChanges::skipped`]
    /// so it is never left out silently.
    pub async fn staged(&self, changes: Vec<Change>) -> StagedChanges {
        let mut runner = self.transform.runner();
        let mut staged = StagedChanges::default();
        // Python functions receive row changes only, so a truncate or a message is not an
        // export's input: it is left out, and not counted as skipped.
        let rows: Vec<(usize, Change)> = changes
            .into_iter()
            .enumerate()
            .filter(|(_, c)| !matches!(c.op, Op::Truncate | Op::Message))
            .collect();
        let (indexes, rows): (Vec<usize>, Vec<Change>) = rows.into_iter().unzip();
        for (index, built) in indexes.into_iter().zip(self.build(&mut runner, rows).await) {
            let (kind, reason) = match built {
                Ok(built) => {
                    staged.changes.extend(built.outputs);
                    continue;
                }
                Err(TrialOutcome::Filtered(_)) => continue,
                Err(TrialOutcome::Failed(error)) => {
                    let kind = format!("{} failed", error.stage.as_str());
                    let reason = format!("{kind}: {}", error.message);
                    (kind, reason)
                }
                Err(TrialOutcome::WouldRetry(reason)) => ("would_retry".to_owned(), reason),
                Err(TrialOutcome::Delivered(_)) => unreachable!("built-ins never deliver"),
            };
            staged.skipped.push(Skipped {
                index,
                kind,
                reason,
            });
        }
        staged
    }

    /// The built-ins of each change (T5 step 4), in order, as the worker stages them: table and
    /// op selection, the schema, the filter, the batch's enrichment lookups, then the built-ins.
    /// `Err`: the change's outcome before step 5.
    // The `Err` is never `Delivered`, so it is small; boxing it would allocate per filtered change
    // (as `Runner::builtins`).
    #[allow(clippy::result_large_err)]
    async fn build(
        &self,
        runner: &mut Runner,
        changes: Vec<Change>,
    ) -> Vec<Result<Built, TrialOutcome>> {
        let mut staged: Vec<Staged> = changes
            .into_iter()
            .map(|change| {
                // The worker selects before it resolves schemas.
                if let Err(reason) = self.transform.selects(&change) {
                    return Staged::Decided(Verdict::Filtered(reason));
                }
                if change.schema.is_none() {
                    return Staged::Decided(Verdict::Failed(TransformError {
                        stage: Stage::Schema,
                        message: format!(
                            "no schema for {}.{} version {}",
                            change.namespace, change.table, change.schema_version
                        ),
                    }));
                }
                match runner.select_and_filter(&change) {
                    Some(verdict) => Staged::Decided(verdict),
                    None => Staged::Finish(change),
                }
            })
            .collect();
        if !self.transform.enrichments().is_empty() {
            enrich_changes(
                &self.transform,
                runner,
                &mut staged,
                &Unrecorded(self.enricher.as_deref()),
            )
            .await;
        }
        // With a Python step the route may read the change as read after the functions
        // rewrote it, as in the worker.
        let keep_as_read = self.python.is_some();
        staged
            .into_iter()
            .map(|staged| match staged {
                Staged::Finish(change) | Staged::Apply(change) => runner
                    .builtins(change, keep_as_read)
                    .map_err(TrialOutcome::from),
                Staged::Decided(verdict) => Err(verdict.into()),
                Staged::Unsent(error) => Err(TrialOutcome::WouldRetry(error.message)),
                // Only the worker makes `Blocked` (a key with parked changes); `build` never does.
                Staged::Blocked(_) => unreachable!("a dry run blocks no key"),
            })
            .collect()
    }

    /// `inputs` through `step`'s functions, one result per input in order, as the worker's
    /// ticks would run them: a call abandoned past its timeout charges its input and the rest
    /// go on in another run; a whole-batch timeout of more than one input charges none and
    /// halves the run (R34). Once the chain's stuck calls are at their cap, the inputs left
    /// would retry: for the whole-batch timeout that put them back, or [`BUSY`] if never sent.
    async fn python(&self, step: &Arc<dyn PythonStep>, inputs: Vec<Vec<Change>>) -> Vec<Chained> {
        let mut done = Vec::with_capacity(inputs.len());
        let mut rest: VecDeque<Vec<Change>> = inputs.into();
        let mut size = rest.len();
        // The inputs at the front of `rest` that a whole-batch timeout put back, with its error:
        // if no run follows (the cap), they would retry for that timeout, not for the cap.
        let mut timed_out: Option<(usize, String)> = None;
        while !rest.is_empty() && !self.stuck.at_cap() {
            timed_out = None;
            let sent: Vec<Vec<Change>> = rest.drain(..size.min(rest.len())).collect();
            let ran = python::run(
                step,
                sent.clone(),
                self.route_fields,
                &self.stuck,
                &self.gauge,
            )
            .await;
            let finished = ran.results.len();
            done.extend(ran.results);
            // Whether the first input without a result is charged, and with what.
            let charged = match ran.stopped {
                None => None,
                // A batch call the step killed past its timeout: as an abandoned one.
                Some(Stopped::Abandoned(f) | Stopped::Killed(f)) => {
                    let function = &step.functions()[f];
                    let error = format!(
                        "python function {} timed out after {:?}",
                        function.name, function.timeout
                    );
                    if ran.whole && sent.len() > 1 {
                        size = (sent.len() / 2).max(1);
                        timed_out = Some((sent.len() - finished, error));
                        None
                    } else {
                        Some(error)
                    }
                }
                Some(Stopped::AtCap) => None,
                Some(Stopped::Panicked) => Some("the python step stopped unexpectedly".to_owned()),
            };
            let mut unsent = sent.into_iter().skip(finished);
            if let Some(error) = charged {
                unsent.next();
                done.push(Chained::Retry(error));
            }
            for input in unsent.rev() {
                rest.push_front(input);
            }
        }
        let (timed_out, error) = timed_out.unwrap_or_default();
        done.extend(rest.into_iter().enumerate().map(|(i, _)| {
            Chained::Retry(if i < timed_out {
                error.clone()
            } else {
                BUSY.to_owned()
            })
        }));
        done
    }
}

/// What [`Chain::staged`] made of a list of changes.
#[derive(Debug, Default)]
pub struct StagedChanges {
    /// What step 5 receives, every output of each change in order.
    pub changes: Vec<Change>,
    /// The changes that failed or would retry before step 5, in order. Filtered ones are not
    /// listed: the pipeline would not deliver them either.
    pub skipped: Vec<Skipped>,
}

/// A change [`Chain::staged`] could not stage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    /// Its position in the list given.
    pub index: usize,
    /// Why, without the message: `<stage> failed`, or `would_retry`.
    pub kind: String,
    /// Why, in full: `<stage> failed: <message>`, or the reason it would retry.
    pub reason: String,
}

fn trial(staged: Vec<Change>, outcome: TrialOutcome) -> Trial {
    Trial { staged, outcome }
}

/// The chain's lookups: neither timed, counted nor logged as the pipeline's (D11).
struct Unrecorded<'e>(Option<&'e dyn Enricher>);

impl Lookup for Unrecorded<'_> {
    fn lookup<'a>(
        &'a self,
        name: &'a str,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<HashMap<String, serde_json::Value>, EnrichError>> {
        Box::pin(async move {
            match self.0 {
                Some(enricher) => enricher.lookup(name, keys).await,
                None => Err(EnrichError {
                    kind: EnrichErrorKind::Connect,
                    message: "no enricher is configured".into(),
                }),
            }
        })
    }

    /// An invalid query fails the dry run's changes (stage `enrich`, P12): a worker's start
    /// would have refused it, so retrying would never help.
    fn query_error_fails(&self) -> bool {
        true
    }
}
