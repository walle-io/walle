//! The produce loop shared by both sinks: enqueue a batch, await every delivery report, and report
//! one outcome per change under the `BatchOutcome` ordering contract.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::future_producer::OwnedDeliveryResult;
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord};
use walle_core::Change;
use walle_core::sink::{BatchOutcome, Delivery, ErrorClass, SinkError};

use crate::record::{TopicTemplate, encode};
use crate::sink::{WalleContext, classify};

/// Reported for a change after an earlier change of its key failed in the same batch.
const EARLIER_KEY_FAILED: &str = "not delivered: an earlier change of its key failed";

/// Reported for changes not enqueued because the local queue stayed full past the deadline.
pub(crate) const QUEUE_FULL: &str = "kafka producer queue full";

/// Reported for changes not produced because the delivery fence became invalid first.
pub(crate) const FENCE_LOST: &str =
    "not produced: the delivery fence is no longer valid (the partition lease was lost)";

/// How the changes of one group key in a batch are handed to librdkafka.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyOrder {
    /// A change is produced only after the previous change of its key was delivered, so a failed
    /// change is never followed in Kafka by a later change of its key. librdkafka alone does not
    /// give that: a queued record that times out (`message.timeout.ms`) leaves a gap, and the
    /// records behind it are still written once the broker is back ("Message timeout
    /// considerations" in librdkafka's INTRODUCTION.md). A key with *k* changes in one batch
    /// takes *k* round trips; different keys are pipelined.
    StopAndWait,
    /// Every change is enqueued at once. Only inside a transaction, which any failure aborts, so
    /// a gap is never visible to `read_committed` consumers.
    Pipelined,
}

fn produce_error(topic: &str, e: &KafkaError) -> SinkError {
    SinkError {
        class: classify(e),
        message: format!("kafka produce to {topic:?}: {e}"),
        status: None,
    }
}

/// The outcome of a delivery report. `Err(_)` of the future is oneshot `Canceled`: the producer
/// was dropped before reporting.
fn delivery_outcome<Canceled>(
    result: Result<OwnedDeliveryResult, Canceled>,
    topic: &str,
) -> Result<(), SinkError> {
    match result {
        Ok(Ok(_)) => Ok(()),
        Ok(Err((e, _))) => Err(produce_error(topic, &e)),
        Err(_) => Err(SinkError::retryable(format!(
            "kafka produce to {topic:?}: delivery canceled (producer closed)"
        ))),
    }
}

/// The delivery report of the change at `index`.
async fn report(
    index: usize,
    topic: String,
    future: DeliveryFuture,
) -> (usize, Result<(), SinkError>) {
    (index, delivery_outcome(future.await, &topic))
}

/// Produce every change of `batch` as one record and await every delivery report. A change waits
/// at most `queue_full_timeout` for room in the local queue; after that it and every change not
/// produced yet are `Retryable` ([`QUEUE_FULL`]). With [`KeyOrder::StopAndWait`] a change whose
/// encode, enqueue or delivery fails stops its key: its later changes in the batch are not
/// produced and are `Retryable`.
///
/// With a `delivery`, every record carries `walle-pipeline`, `walle-partition`, `walle-epoch` and
/// its offset, and `delivery.fence` is checked immediately before each record is handed to the
/// producer. The first invalid answer stops the batch: that change and every change not produced
/// yet are `Retryable` ([`FENCE_LOST`]); the changes produced before it keep their real outcomes.
///
/// Residual: a record already handed to librdkafka's queue before the fence turned invalid is not
/// recalled. It can still be sent, also after the owner resumed or a new owner took over, so
/// receivers must still reject by `walle-epoch` or deduplicate by `offset`.
pub(crate) async fn produce_all(
    producer: &FutureProducer<WalleContext>,
    template: &TopicTemplate,
    batch: &[Change],
    traceparent: Option<&str>,
    queue_full_timeout: Duration,
    delivery: Option<Delivery<'_>>,
    order: KeyOrder,
) -> BatchOutcome {
    let keys: Vec<Bytes> = batch.iter().map(Change::group_key).collect();
    let mut outcomes: Vec<Option<Result<(), SinkError>>> = vec![None; batch.len()];
    let mut in_flight = FuturesUnordered::new();
    // Under `StopAndWait`: the keys with a change in flight (or released and about to be
    // produced), each with its later changes waiting for that delivery.
    let mut busy: HashMap<Bytes, VecDeque<usize>> = HashMap::new();
    // Changes whose key's previous change was delivered: produced before the rest of the batch.
    let mut released: VecDeque<usize> = VecDeque::new();
    // Keys with a failed change: nothing more of them is produced. Empty on the happy path.
    let mut failed: HashSet<Bytes> = HashSet::new();
    // Why nothing more of the batch is produced (fence lost, queue full).
    let mut stopped: Option<SinkError> = None;
    let mut next = 0;

    // Settle one delivery report: record it and release or fail the rest of its key.
    let mut settle = |(index, outcome): (usize, Result<(), SinkError>),
                      busy: &mut HashMap<Bytes, VecDeque<usize>>,
                      released: &mut VecDeque<usize>,
                      failed: &mut HashSet<Bytes>,
                      stopped: &Option<SinkError>| {
        let key = &keys[index];
        let ok = outcome.is_ok();
        outcomes[index] = Some(outcome);
        if !ok {
            failed.insert(key.clone());
        }
        let Some(waiting) = busy.get_mut(key) else {
            return;
        };
        if ok
            && stopped.is_none()
            && let Some(following) = waiting.pop_front()
        {
            released.push_back(following);
        } else {
            // A failed key's waiting changes get their outcome at the end (EARLIER_KEY_FAILED,
            // or the reason the batch stopped).
            busy.remove(key);
        }
    };

    'changes: loop {
        let index = if let Some(index) = released.pop_front() {
            if stopped.is_some() {
                // Released before the batch stopped: not produced.
                continue;
            }
            index
        } else if stopped.is_none() && next < batch.len() {
            next += 1;
            let index = next - 1;
            let key = &keys[index];
            if failed.contains(key) {
                continue;
            }
            if order == KeyOrder::StopAndWait {
                if let Some(waiting) = busy.get_mut(key) {
                    waiting.push_back(index);
                    continue;
                }
                busy.insert(key.clone(), VecDeque::new());
            }
            index
        } else {
            match in_flight.next().await {
                Some(report) => {
                    settle(report, &mut busy, &mut released, &mut failed, &stopped);
                    continue;
                }
                None => break,
            }
        };

        let change = &batch[index];
        let key = &keys[index];
        let fencing = delivery.map(|d| d.fencing(index));
        let encoded = match encode(template, change, traceparent, fencing) {
            Ok(e) => e,
            Err(e) => {
                settle(
                    (index, Err(e)),
                    &mut busy,
                    &mut released,
                    &mut failed,
                    &stopped,
                );
                continue;
            }
        };
        let headers = encoded.headers.iter().fold(
            OwnedHeaders::new_with_capacity(encoded.headers.len()),
            |h, (key, value)| {
                h.insert(Header {
                    key: key.as_ref(),
                    value: Some(value.as_slice()),
                })
            },
        );
        let mut record = FutureRecord::to(&encoded.topic)
            .key(encoded.key.as_ref())
            .payload(encoded.value.as_slice())
            .headers(headers);
        let mut queue_full_since: Option<Instant> = None;
        loop {
            if delivery.is_some_and(|d| !d.fence.is_valid()) {
                stopped = Some(SinkError::retryable(FENCE_LOST));
                busy.remove(key);
                continue 'changes;
            }
            match producer.send_result(record) {
                Ok(future) => {
                    in_flight.push(report(index, encoded.topic.clone(), future));
                    break;
                }
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back)) => {
                    record = back;
                    let since = *queue_full_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= queue_full_timeout {
                        // Other deliveries keep the queue full: give up on this change and
                        // the rest of the batch; what is enqueued is still awaited.
                        stopped = Some(SinkError::retryable(QUEUE_FULL));
                        busy.remove(key);
                        continue 'changes;
                    }
                    // Make room: wait for an outstanding delivery, then retry.
                    match in_flight.next().await {
                        Some(report) => {
                            settle(report, &mut busy, &mut released, &mut failed, &stopped);
                        }
                        None => tokio::time::sleep(Duration::from_millis(1)).await,
                    }
                }
                Err((e, _)) => {
                    let error = produce_error(&encoded.topic, &e);
                    settle(
                        (index, Err(error)),
                        &mut busy,
                        &mut released,
                        &mut failed,
                        &stopped,
                    );
                    break;
                }
            }
        }
    }

    // Not produced: after a failure of its key, or after the batch stopped.
    let outcomes = outcomes
        .into_iter()
        .zip(&keys)
        .map(|(outcome, key)| match outcome {
            Some(outcome) => outcome,
            None => Err(match &stopped {
                Some(reason) if !failed.contains(key) => reason.clone(),
                _ => SinkError::retryable(EARLIER_KEY_FAILED),
            }),
        })
        .collect();
    enforce_key_order(batch, outcomes)
}

/// The `BatchOutcome` ordering contract: after the first failed change of a group key, later
/// changes of that key are reported `Retryable` (a later change's own `Fatal` is kept).
fn enforce_key_order(batch: &[Change], outcomes: BatchOutcome) -> BatchOutcome {
    let mut failed: HashSet<Bytes> = HashSet::new();
    batch
        .iter()
        .zip(outcomes)
        .map(|(change, outcome)| {
            if failed.is_empty() && outcome.is_ok() {
                return outcome;
            }
            let key = change.group_key();
            if failed.contains(&key) {
                match outcome {
                    Err(e) if e.class == ErrorClass::Fatal => Err(e),
                    _ => Err(SinkError::retryable(EARLIER_KEY_FAILED)),
                }
            } else {
                if outcome.is_err() {
                    failed.insert(key);
                }
                outcome
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use walle_core::sink::{AlwaysValid, Delivery, DeliveryFence};
    use walle_testkit::change;

    /// Valid for its first `valid` checks, invalid after; counts the checks.
    struct FlipAfter {
        valid: usize,
        checks: AtomicUsize,
    }

    impl DeliveryFence for FlipAfter {
        fn is_valid(&self) -> bool {
            self.checks.fetch_add(1, Ordering::SeqCst) < self.valid
        }
    }

    /// A producer with no broker: records queue and time out after 200 ms.
    fn offline_producer() -> crate::sink::Producer {
        let mut props = std::collections::BTreeMap::new();
        props.insert("bootstrap.servers".to_owned(), "127.0.0.1:1".to_owned());
        props.insert("message.timeout.ms".to_owned(), "200".to_owned());
        crate::sink::build_producer(&props).unwrap()
    }

    fn distinct_keys(n: u64) -> Vec<Change> {
        (1..=n).map(|i| change("main", i, i as i64)).collect()
    }

    #[tokio::test]
    async fn fence_lost_midway_stops_producing_the_rest() {
        let producer = offline_producer();
        let template = TopicTemplate::parse("cdc").unwrap();
        let batch = distinct_keys(5);
        let fence = FlipAfter {
            valid: 2,
            checks: AtomicUsize::new(0),
        };
        let delivery = Delivery {
            pipeline: "p",
            partition: 1,
            epoch: 4,
            offsets: &[10, 11, 12, 13, 14],
            fence: &fence,
        };
        let outcome = produce_all(
            &producer,
            &template,
            &batch,
            None,
            Duration::from_secs(1),
            Some(delivery),
            KeyOrder::StopAndWait,
        )
        .await;
        assert_eq!(outcome.len(), 5);
        // The two produced changes keep their real outcome (no broker: timed out).
        for o in &outcome[..2] {
            let e = o.as_ref().unwrap_err();
            assert!(e.message.contains("kafka produce to"), "{}", e.message);
        }
        // The rest were never handed to the producer.
        for o in &outcome[2..] {
            assert_eq!(o, &Err(SinkError::retryable(FENCE_LOST)));
        }
        // Checked once per record, and not again after the first invalid answer.
        assert_eq!(fence.checks.load(Ordering::SeqCst), 3);
    }

    /// The fence is checked once per produce attempt, so its count is the number of records
    /// handed to librdkafka.
    async fn produce_attempts(order: KeyOrder) -> (BatchOutcome, usize) {
        let producer = offline_producer();
        let template = TopicTemplate::parse("cdc").unwrap();
        // Keys: k1, k1, k2. No broker: k1's first change times out.
        let batch = vec![
            change("main", 1, 1),
            change("main", 2, 1),
            change("main", 3, 2),
        ];
        let fence = FlipAfter {
            valid: usize::MAX,
            checks: AtomicUsize::new(0),
        };
        let delivery = Delivery {
            pipeline: "p",
            partition: 0,
            epoch: 1,
            offsets: &[1, 2, 3],
            fence: &fence,
        };
        let outcome = produce_all(
            &producer,
            &template,
            &batch,
            None,
            Duration::from_secs(1),
            Some(delivery),
            order,
        )
        .await;
        (outcome, fence.checks.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn stop_and_wait_never_produces_after_a_failed_change_of_its_key() {
        let (outcome, attempts) = produce_attempts(KeyOrder::StopAndWait).await;
        // k1's second change waited for its first, which failed: never handed to librdkafka.
        assert_eq!(attempts, 2);
        assert!(
            outcome[0]
                .as_ref()
                .unwrap_err()
                .message
                .contains("kafka produce to")
        );
        assert_eq!(outcome[1], Err(SinkError::retryable(EARLIER_KEY_FAILED)));
        assert!(
            outcome[2]
                .as_ref()
                .unwrap_err()
                .message
                .contains("kafka produce to")
        );
    }

    #[tokio::test]
    async fn pipelined_enqueues_every_change_at_once() {
        let (outcome, attempts) = produce_attempts(KeyOrder::Pipelined).await;
        assert_eq!(attempts, 3);
        assert_eq!(outcome[1], Err(SinkError::retryable(EARLIER_KEY_FAILED)));
    }

    #[tokio::test]
    async fn invalid_fence_produces_nothing() {
        let producer = offline_producer();
        let template = TopicTemplate::parse("cdc").unwrap();
        let batch = distinct_keys(3);
        let fence = FlipAfter {
            valid: 0,
            checks: AtomicUsize::new(0),
        };
        let delivery = Delivery {
            pipeline: "p",
            partition: 0,
            epoch: 1,
            offsets: &[],
            fence: &fence,
        };
        let outcome = produce_all(
            &producer,
            &template,
            &batch,
            None,
            Duration::from_secs(1),
            Some(delivery),
            KeyOrder::StopAndWait,
        )
        .await;
        assert_eq!(outcome, vec![Err(SinkError::retryable(FENCE_LOST)); 3]);
        assert_eq!(rdkafka::producer::Producer::in_flight_count(&producer), 0);
    }

    #[tokio::test]
    async fn short_offsets_never_panic() {
        let producer = offline_producer();
        let template = TopicTemplate::parse("cdc").unwrap();
        let batch = distinct_keys(3);
        let delivery = Delivery {
            pipeline: "p",
            partition: 0,
            epoch: 1,
            offsets: &[7],
            fence: &AlwaysValid,
        };
        let outcome = produce_all(
            &producer,
            &template,
            &batch,
            None,
            Duration::from_secs(1),
            Some(delivery),
            KeyOrder::StopAndWait,
        )
        .await;
        assert_eq!(outcome.len(), 3);
    }

    #[test]
    fn canceled_delivery_is_retryable() {
        let e = delivery_outcome(Err(()), "t").unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.contains("canceled"), "{}", e.message);
    }

    #[test]
    fn later_changes_of_a_failed_key_are_retryable() {
        // Keys: k1, k1, k2, k1, k1, k2.
        let batch: Vec<Change> = [1, 1, 2, 1, 1, 2]
            .iter()
            .enumerate()
            .map(|(i, k)| change("main", i as u64 + 1, *k))
            .collect();
        let outcomes = vec![
            Ok(()),
            Err(SinkError::fatal("too large")),
            Ok(()),
            Ok(()),
            Err(SinkError::fatal("own fatal")),
            Err(SinkError::retryable("timed out")),
        ];
        let got = enforce_key_order(&batch, outcomes);
        assert_eq!(
            got,
            vec![
                Ok(()),
                Err(SinkError::fatal("too large")),
                Ok(()),
                Err(SinkError::retryable(EARLIER_KEY_FAILED)),
                Err(SinkError::fatal("own fatal")),
                // The first failure of k2 keeps its own error.
                Err(SinkError::retryable("timed out")),
            ]
        );
    }
}
