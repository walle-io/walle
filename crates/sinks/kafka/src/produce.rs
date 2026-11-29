//! The produce loop shared by both sinks: enqueue a batch, await every delivery report, and report
//! one outcome per change under the `BatchOutcome` ordering contract.

use std::collections::{HashSet, VecDeque};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::future_producer::OwnedDeliveryResult;
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord};
use walle_core::Change;
use walle_core::sink::{BatchOutcome, ErrorClass, SinkError};

use crate::record::{TopicTemplate, encode};
use crate::sink::{WalleContext, classify};

/// Reported for a change after an earlier change of its key failed in the same batch.
const EARLIER_KEY_FAILED: &str = "not delivered: an earlier change of its key failed";

/// Reported for changes not enqueued because the local queue stayed full past the deadline.
pub(crate) const QUEUE_FULL: &str = "kafka producer queue full";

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

/// An enqueued change waiting for its delivery report.
struct InFlight {
    index: usize,
    topic: String,
    future: DeliveryFuture,
}

impl InFlight {
    async fn outcome(self) -> (usize, Result<(), SinkError>) {
        let result = self.future.await;
        (self.index, delivery_outcome(result, &self.topic))
    }
}

/// Produce every change of `batch` as one record and await every delivery report. A change waits
/// at most `queue_full_timeout` for room in the local queue; after that it and the rest of the
/// batch are `Retryable`.
pub(crate) async fn produce_all(
    producer: &FutureProducer<WalleContext>,
    template: &TopicTemplate,
    batch: &[Change],
    traceparent: Option<&str>,
    queue_full_timeout: Duration,
) -> BatchOutcome {
    let mut outcomes: Vec<Option<Result<(), SinkError>>> = vec![None; batch.len()];
    let mut in_flight: VecDeque<InFlight> = VecDeque::new();

    // Keys whose change failed before reaching Kafka: their later changes are not sent at
    // all, so Kafka never holds them out of order. Empty on the happy path.
    let mut failed_at_enqueue: HashSet<Bytes> = HashSet::new();

    'changes: for (index, change) in batch.iter().enumerate() {
        if !failed_at_enqueue.is_empty() && failed_at_enqueue.contains(&change.group_key()) {
            outcomes[index] = Some(Err(SinkError::retryable(EARLIER_KEY_FAILED)));
            continue;
        }
        let encoded = match encode(template, change, traceparent) {
            Ok(e) => e,
            Err(e) => {
                outcomes[index] = Some(Err(e));
                failed_at_enqueue.insert(change.group_key());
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
            match producer.send_result(record) {
                Ok(future) => {
                    in_flight.push_back(InFlight {
                        index,
                        topic: encoded.topic.clone(),
                        future,
                    });
                    break;
                }
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back)) => {
                    record = back;
                    let since = *queue_full_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= queue_full_timeout {
                        // Other deliveries keep the queue full: give up on this change and
                        // the rest of the batch; what is enqueued is still awaited below.
                        for outcome in &mut outcomes[index..] {
                            if outcome.is_none() {
                                *outcome = Some(Err(SinkError::retryable(QUEUE_FULL)));
                            }
                        }
                        break 'changes;
                    }
                    // Make room: wait for the oldest outstanding delivery, then retry.
                    match in_flight.pop_front() {
                        Some(oldest) => {
                            let (i, outcome) = oldest.outcome().await;
                            outcomes[i] = Some(outcome);
                        }
                        None => tokio::time::sleep(Duration::from_millis(1)).await,
                    }
                }
                Err((e, _)) => {
                    outcomes[index] = Some(Err(produce_error(&encoded.topic, &e)));
                    failed_at_enqueue.insert(change.group_key());
                    break;
                }
            }
        }
    }
    for pending in in_flight {
        let (i, outcome) = pending.outcome().await;
        outcomes[i] = Some(outcome);
    }

    enforce_key_order(
        batch,
        outcomes
            .into_iter()
            .map(|o| o.expect("every change has an outcome"))
            .collect(),
    )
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
    use walle_testkit::change;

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
