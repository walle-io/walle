//! A pipeline's developer loop in the API (plan 16d): its [`Chain`] and the flag that lets one
//! dry run or sample export of it run at a time in this process (D10).
//!
//! The binary builds one [`DevLoop`] per pipeline for the API role, with the API's own enricher
//! and Python step (D5), into [`ApiState::devloop`](crate::state::ApiState::devloop). The routes
//! are in [`crate::routes::devloop`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use walle_worker::chain::Chain;

/// One pipeline's dry-run chain and its busy flag.
pub struct DevLoop {
    chain: Chain,
    running: AtomicBool,
    deadline: Duration,
}

/// The whole of a dry run or export, sampling and chain, finishes within this (D10), under the
/// API's 30 s request timeout.
pub const DEADLINE: Duration = Duration::from_secs(25);

impl DevLoop {
    pub fn new(chain: Chain) -> Self {
        Self {
            chain,
            running: AtomicBool::new(false),
            deadline: DEADLINE,
        }
    }

    /// This dev loop with requests bounded by `deadline` instead of [`DEADLINE`] (for tests).
    pub fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    /// How long a request may take, sampling and chain together.
    pub fn deadline(&self) -> Duration {
        self.deadline
    }

    pub fn chain(&self) -> &Chain {
        &self.chain
    }

    /// Marks a dry run or export as running, until the returned guard drops; `None` when one
    /// already is.
    pub fn start(self: &Arc<Self>) -> Option<Running> {
        self.running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Running(Arc::clone(self)))
    }

    /// True while a dry run or export runs.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }
}

/// A running dry run or export of a [`DevLoop`]; dropping it ends it.
pub struct Running(Arc<DevLoop>);

impl Running {
    pub fn devloop(&self) -> &Arc<DevLoop> {
        &self.0
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.running.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry::metrics::MeterProvider as _;
    use walle_transform::Transform;

    use super::*;

    #[test]
    fn one_run_at_a_time() {
        let meter = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
        let chain = Chain::new(
            "p",
            Arc::new(Transform::identity()),
            None,
            None,
            &[],
            1,
            &meter,
        );
        let devloop = Arc::new(DevLoop::new(chain));
        let running = devloop.start().expect("idle");
        assert!(devloop.is_running());
        assert!(devloop.start().is_none(), "busy");
        drop(running);
        assert!(!devloop.is_running());
        assert!(devloop.start().is_some(), "idle again");
    }
}
