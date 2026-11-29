//! Pipeline controls (D19): an operator's pause of a pipeline, stored in the system DB so every
//! process sees it and it survives restarts.
//!
//! A pause stops the pipeline's workers only: its reader keeps streaming into the log. Each
//! worker holds a [`PauseGate`] and checks it where no sink transaction or uncommitted batch is
//! open, so an in-flight batch always finishes first.
//!
//! **Time.** `changed_at` is `i64` unix microseconds, stamped by the store.

use async_trait::async_trait;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// The stored control state of one pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineControl {
    pub pipeline: String,
    pub paused: bool,
    /// Why, as the operator gave it.
    pub reason: Option<String>,
    /// Who changed it last (the principal's subject).
    pub changed_by: String,
    /// When it last changed, stamped by the store.
    pub changed_at: i64,
}

#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    #[error("pipeline controls: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

#[async_trait]
pub trait ControlStore: Send + Sync {
    /// Stores `paused` (with `reason`, by `by`) for `pipeline`, stamping `changed_at`, and
    /// tells every watcher, in one transaction. Setting the state it already has still writes:
    /// `changed_by`, `reason` and `changed_at` are updated.
    async fn set_paused(
        &self,
        pipeline: &str,
        paused: bool,
        reason: Option<&str>,
        by: &str,
    ) -> Result<PipelineControl, ControlError>;

    /// The control row of `pipeline`; `None` when it was never set (not paused).
    async fn get(&self, pipeline: &str) -> Result<Option<PipelineControl>, ControlError>;

    /// Every control row, ordered by pipeline.
    async fn all(&self) -> Result<Vec<PipelineControl>, ControlError>;
}

/// What a worker checks before each step: `true` while its pipeline is paused.
#[derive(Debug, Clone)]
pub struct PauseGate(watch::Receiver<bool>);

impl PauseGate {
    /// A gate that follows `receiver`.
    pub fn new(receiver: watch::Receiver<bool>) -> Self {
        Self(receiver)
    }

    /// A gate that is never paused.
    pub fn never() -> Self {
        Self(watch::channel(false).1)
    }

    pub fn is_paused(&self) -> bool {
        *self.0.borrow()
    }

    /// Returns once the gate is not paused, or `shutdown` fired. If the sender is gone while
    /// paused (its watcher stopped), only `shutdown` ends the wait.
    pub async fn wait_resumed(&mut self, shutdown: &CancellationToken) {
        let resumed = tokio::select! {
            () = shutdown.cancelled() => return,
            // Not the `Ref` itself: it must not be held across the await below.
            resumed = self.0.wait_for(|paused| !*paused) => resumed.is_ok(),
        };
        if !resumed {
            shutdown.cancelled().await;
        }
    }
}

impl Default for PauseGate {
    fn default() -> Self {
        Self::never()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn never_is_not_paused() {
        assert!(!PauseGate::never().is_paused());
        assert!(!PauseGate::default().is_paused());
    }

    #[tokio::test]
    async fn wait_resumed_returns_on_resume_or_shutdown() {
        let (tx, rx) = watch::channel(true);
        let mut gate = PauseGate::new(rx);
        assert!(gate.is_paused());
        let shutdown = CancellationToken::new();
        let waiting = tokio::time::timeout(Duration::from_millis(50), gate.wait_resumed(&shutdown));
        assert!(waiting.await.is_err(), "still paused");
        tx.send(false).unwrap();
        gate.wait_resumed(&shutdown).await;
        assert!(!gate.is_paused());

        tx.send(true).unwrap();
        shutdown.cancel();
        gate.wait_resumed(&shutdown).await;
        assert!(gate.is_paused(), "shutdown ends the wait, the pause holds");
    }

    #[tokio::test]
    async fn sender_gone_while_paused_waits_for_shutdown() {
        let (tx, rx) = watch::channel(true);
        let mut gate = PauseGate::new(rx);
        drop(tx);
        let shutdown = CancellationToken::new();
        let waiting = tokio::time::timeout(Duration::from_millis(50), gate.wait_resumed(&shutdown));
        assert!(waiting.await.is_err(), "no busy return");
        shutdown.cancel();
        gate.wait_resumed(&shutdown).await;
    }
}
