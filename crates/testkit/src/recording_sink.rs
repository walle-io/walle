use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use async_trait::async_trait;
use bytes::Bytes;
use walle_core::sink::{BatchOutcome, Delivery, Sink, SinkError};
use walle_core::{Change, Position};

/// What one fenced sink call was handed: the [`Delivery`] context and the batch.
#[derive(Debug, Clone)]
pub struct RecordedDelivery {
    pub pipeline: String,
    pub partition: u32,
    pub epoch: u64,
    pub offsets: Vec<u64>,
    /// `delivery.fence.is_valid()` when the call started (after the `on_call` hook, if any).
    pub fence_valid: bool,
    pub changes: Vec<Change>,
}

impl RecordedDelivery {
    pub(crate) fn of(batch: &[Change], delivery: Delivery<'_>) -> Self {
        Self {
            pipeline: delivery.pipeline.to_owned(),
            partition: delivery.partition,
            epoch: delivery.epoch,
            offsets: delivery.offsets.to_vec(),
            fence_valid: delivery.fence.is_valid(),
            changes: batch.to_vec(),
        }
    }
}

type FailFn = Box<dyn Fn(&Change, usize) -> Option<SinkError> + Send + Sync>;
type HookFn = Box<dyn Fn() + Send + Sync>;

/// A [`Sink`] for tests that records every `deliver_fenced` call ([`RecordedDelivery`]) and
/// counts plain `deliver` calls, so a test can check the context the worker passes.
///
/// `failing` decides per change (given how many times a change at that position was attempted
/// before) whether it fails. The ordering contract holds: after a change fails, the later changes
/// of its group key in the batch fail `Retryable`. With `whole_batch`, any failure fails every
/// change of the call (a sink without per-message outcomes).
pub struct RecordingSink {
    deliveries: Mutex<Vec<RecordedDelivery>>,
    plain: AtomicUsize,
    attempts: Mutex<HashMap<Position, usize>>,
    fail: FailFn,
    whole_batch: bool,
    hook: HookFn,
}

impl Default for RecordingSink {
    fn default() -> Self {
        Self::new()
    }
}

impl RecordingSink {
    /// Delivers everything.
    pub fn new() -> Self {
        Self {
            deliveries: Mutex::default(),
            plain: AtomicUsize::new(0),
            attempts: Mutex::default(),
            fail: Box::new(|_, _| None),
            whole_batch: false,
            hook: Box::new(|| {}),
        }
    }

    /// Fail a change when `fail(change, earlier attempts)` says so.
    pub fn failing(
        mut self,
        fail: impl Fn(&Change, usize) -> Option<SinkError> + Send + Sync + 'static,
    ) -> Self {
        self.fail = Box::new(fail);
        self
    }

    /// Any failure fails the whole call.
    pub fn whole_batch(mut self) -> Self {
        self.whole_batch = true;
        self
    }

    /// Run `hook` at the start of every fenced call, before the fence is read.
    pub fn on_call(mut self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.hook = Box::new(hook);
        self
    }

    fn lock(&self) -> MutexGuard<'_, Vec<RecordedDelivery>> {
        self.deliveries.lock().expect("deliveries lock")
    }

    /// Every fenced call so far, in call order.
    pub fn deliveries(&self) -> Vec<RecordedDelivery> {
        self.lock().clone()
    }

    /// Number of plain `deliver` calls (not made through `deliver_fenced`).
    pub fn plain_calls(&self) -> usize {
        self.plain.load(Ordering::SeqCst)
    }

    fn outcome(&self, batch: &[Change]) -> BatchOutcome {
        let mut attempts = self.attempts.lock().expect("attempts lock");
        let mut failed: HashSet<Bytes> = HashSet::new();
        let mut outcome: BatchOutcome = batch
            .iter()
            .map(|c| {
                let tried = attempts.entry(c.position.clone()).or_default();
                let earlier = *tried;
                *tried += 1;
                let key = c.group_key();
                if failed.contains(&key) {
                    return Err(SinkError::retryable("an earlier change of the key failed"));
                }
                match (self.fail)(c, earlier) {
                    Some(error) => {
                        failed.insert(key);
                        Err(error)
                    }
                    None => Ok(()),
                }
            })
            .collect();
        if self.whole_batch
            && let Some(error) = outcome.iter().find_map(|r| r.clone().err())
        {
            outcome = batch.iter().map(|_| Err(error.clone())).collect();
        }
        outcome
    }
}

#[async_trait]
impl Sink for RecordingSink {
    fn kind(&self) -> &'static str {
        "recording"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.plain.fetch_add(1, Ordering::SeqCst);
        self.outcome(batch)
    }

    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        (self.hook)();
        self.lock().push(RecordedDelivery::of(batch, delivery));
        self.outcome(batch)
    }
}

#[cfg(test)]
mod tests {
    use walle_core::sink::{AlwaysValid, DeliveryFence};

    use super::*;
    use crate::{change, sink_conformance};

    struct Invalid;

    impl DeliveryFence for Invalid {
        fn is_valid(&self) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn recording_sink_conformance() {
        let sink = RecordingSink::new();
        sink_conformance::run_all(
            &sink,
            walle_core::sink::SinkCapabilities {
                guarantees: &[walle_core::sink::DeliveryGuarantee::AtLeastOnce],
                per_message_outcome: true,
            },
            sink_conformance::sample_changes(),
        )
        .await;
    }

    #[tokio::test]
    async fn records_the_delivery_context() {
        let sink = RecordingSink::new();
        let batch = vec![change("s", 1, 1), change("s", 2, 2)];
        let delivery = Delivery {
            pipeline: "p",
            partition: 3,
            epoch: 9,
            offsets: &[10, 11],
            fence: &Invalid,
        };
        assert_eq!(sink.deliver_fenced(&batch, delivery).await.len(), 2);
        let recorded = sink.deliveries();
        assert_eq!(recorded.len(), 1);
        let d = &recorded[0];
        assert_eq!((d.pipeline.as_str(), d.partition, d.epoch), ("p", 3, 9));
        assert_eq!(d.offsets, vec![10, 11]);
        assert!(!d.fence_valid);
        assert_eq!(d.changes, batch);
        assert_eq!(sink.plain_calls(), 0);
    }

    #[tokio::test]
    async fn failing_keeps_key_order_and_whole_batch_fails_all() {
        let batch = vec![change("s", 1, 1), change("s", 2, 1), change("s", 3, 2)];
        let fence = AlwaysValid;
        let delivery = Delivery {
            pipeline: "p",
            partition: 0,
            epoch: 1,
            offsets: &[1, 2, 3],
            fence: &fence,
        };
        let first = |c: &Change, earlier: usize| {
            (c.position == change("s", 1, 1).position && earlier == 0)
                .then(|| SinkError::retryable("once"))
        };
        let sink = RecordingSink::new().failing(first);
        let outcome = sink.deliver_fenced(&batch, delivery).await;
        assert!(outcome[0].is_err() && outcome[1].is_err() && outcome[2].is_ok());
        assert!(
            sink.deliver_fenced(&batch, delivery)
                .await
                .iter()
                .all(Result::is_ok)
        );

        let sink = RecordingSink::new().failing(first).whole_batch();
        assert!(sink.deliver(&batch).await.iter().all(Result::is_err));
        assert_eq!(sink.plain_calls(), 1);
    }
}
