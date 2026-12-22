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
use walle_core::sink::{BatchOutcome, Delivery, EARLIER_KEY_FAILED, ErrorClass, SinkError};

use crate::record::{TopicTemplate, encode};
use crate::sink::{WalleContext, classify};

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

/// A record as [`produce_all`] builds it: key and payload borrowed from the encoded change.
pub(crate) type Record<'a> = FutureRecord<'a, [u8], [u8]>;

/// Hands one record to librdkafka's queue: the only way [`produce_all`] produces. A seam so
/// tests can count exactly which records reached the producer; librdkafka's own queue length
/// (`rd_kafka_outq_len`) also counts queued log and error events, so it cannot tell.
pub(crate) trait Enqueue {
    /// [`FutureProducer::send_result`] (whose error hands the record back, hence its size).
    #[allow(clippy::result_large_err)]
    fn enqueue<'a>(&self, record: Record<'a>) -> Result<DeliveryFuture, (KafkaError, Record<'a>)>;
}

impl Enqueue for FutureProducer<WalleContext> {
    fn enqueue<'a>(&self, record: Record<'a>) -> Result<DeliveryFuture, (KafkaError, Record<'a>)> {
        self.send_result(record)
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
/// With a `delivery`, every record carries `walle-pipeline`, `walle-partition`, `walle-epoch`
/// (a replayed change: the replay headers, never `walle-epoch`) and its offset, and `delivery.fence` is checked immediately before each record is handed to the
/// producer. The first invalid answer stops the batch: that change and every change not produced
/// yet are `Retryable` ([`FENCE_LOST`]); the changes produced before it keep their real outcomes.
///
/// Residual: a record already handed to librdkafka's queue before the fence turned invalid is not
/// recalled. It can still be sent, also after the owner resumed or a new owner took over, so
/// receivers must still reject by `walle-epoch` or deduplicate by `offset`.
pub(crate) async fn produce_all(
    producer: &impl Enqueue,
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
        let fencing = delivery.map(|d| d.fencing(index, change));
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
            match producer.enqueue(record) {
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

    /// A real producer that counts the records handed to it. The count, not librdkafka's
    /// `in_flight_count`, tells what was produced: `rd_kafka_outq_len` also counts the log and
    /// error events an offline producer queues on its main queue, so it can be 2 with nothing
    /// produced.
    struct Counting {
        inner: crate::sink::Producer,
        enqueued: AtomicUsize,
    }

    impl Counting {
        fn enqueued(&self) -> usize {
            self.enqueued.load(Ordering::SeqCst)
        }
    }

    impl Enqueue for Counting {
        fn enqueue<'a>(
            &self,
            record: Record<'a>,
        ) -> Result<DeliveryFuture, (KafkaError, Record<'a>)> {
            self.enqueued.fetch_add(1, Ordering::SeqCst);
            self.inner.enqueue(record)
        }
    }

    /// A producer with no broker: records queue and time out after 200 ms.
    fn offline_producer() -> Counting {
        let mut props = std::collections::BTreeMap::new();
        props.insert("bootstrap.servers".to_owned(), "127.0.0.1:1".to_owned());
        props.insert("message.timeout.ms".to_owned(), "200".to_owned());
        Counting {
            inner: crate::sink::build_producer(&props).unwrap(),
            enqueued: AtomicUsize::new(0),
        }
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
        assert_eq!(producer.enqueued(), 2);
    }

    /// The records handed to librdkafka; the fence is checked once before each.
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
        assert_eq!(fence.checks.load(Ordering::SeqCst), producer.enqueued());
        (outcome, producer.enqueued())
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
    async fn produce_orders_by_group_key_not_record_key() {
        use std::sync::Arc;
        use walle_core::{Route, RouteValue};
        let producer = offline_producer();
        let template = TopicTemplate::parse("cdc").unwrap();
        // One source key, two different route keys: still one key to walle.
        let mut batch = vec![change("main", 1, 1), change("main", 2, 1)];
        for (c, k) in batch.iter_mut().zip(["a", "b"]) {
            c.route = Some(Arc::new(Route(
                [("key".to_owned(), RouteValue::Text(k.into()))].into(),
            )));
        }
        let outcome = produce_all(
            &producer,
            &template,
            &batch,
            None,
            Duration::from_secs(1),
            None,
            KeyOrder::StopAndWait,
        )
        .await;
        // The first fails (no broker); the second waited for it and is held, never enqueued.
        assert_eq!(producer.enqueued(), 1);
        assert!(outcome[0].is_err());
        assert_eq!(outcome[1], Err(SinkError::retryable(EARLIER_KEY_FAILED)));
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
        // Nothing reached librdkafka, and the fence was asked once: the batch stopped there.
        assert_eq!(producer.enqueued(), 0);
        assert_eq!(fence.checks.load(Ordering::SeqCst), 1);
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

    fn replayed(mut c: walle_core::Change) -> walle_core::Change {
        c.replay = Some(std::sync::Arc::new(walle_core::replay::ReplayMark {
            id: walle_core::replay::ReplayId("rp-7".into()),
            epoch: 5,
        }));
        c
    }

    /// Keeps the headers of every record and refuses it, so nothing waits for a broker.
    #[derive(Default)]
    struct Headers(std::sync::Mutex<Vec<Vec<(String, String)>>>);

    impl Enqueue for Headers {
        fn enqueue<'a>(
            &self,
            record: Record<'a>,
        ) -> Result<DeliveryFuture, (KafkaError, Record<'a>)> {
            use rdkafka::message::Headers as _;
            let headers = record.headers.as_ref().unwrap();
            let headers = headers
                .iter()
                .map(|h| {
                    let value = String::from_utf8_lossy(h.value.unwrap()).into_owned();
                    (h.key.to_owned(), value)
                })
                .collect();
            self.0.lock().unwrap().push(headers);
            Err((KafkaError::Canceled, record))
        }
    }

    async fn headers_of(c: &Change, fenced: bool) -> Vec<(String, String)> {
        let producer = Headers::default();
        let delivery = Delivery {
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offsets: &[41],
            fence: &AlwaysValid,
        };
        produce_all(
            &producer,
            &TopicTemplate::parse("cdc").unwrap(),
            std::slice::from_ref(c),
            None,
            Duration::from_secs(1),
            fenced.then_some(delivery),
            KeyOrder::StopAndWait,
        )
        .await;
        let mut sent = producer.0.lock().unwrap();
        sent.pop().expect("one record")
    }

    fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[tokio::test]
    async fn replay_headers_never_carry_walle_epoch() {
        use walle_core::payload::hex;
        let live = change("main", 1, 7);
        let mut c = replayed(live.clone());
        let (key, of) = (hex(&c.idempotency_key()), hex(&live.idempotency_key()));
        let expected = |fencing: &[(&str, &str)]| {
            let mut list = vec![
                ("walle-idempotency-key", key.as_str()),
                ("walle-schema-version", "1"),
                ("walle-op", "insert"),
                ("walle-origin", "stream"),
                ("walle-source", "main"),
                ("walle-payload-version", "1"),
            ];
            list.extend_from_slice(fencing);
            list.push(("walle-replay-epoch", "5"));
            list.push(("walle-replay-of", of.as_str()));
            pairs(&list)
        };
        assert_eq!(
            headers_of(&c, true).await,
            expected(&[
                ("walle-pipeline", "hooks"),
                ("walle-partition", "3"),
                ("walle-replay-id", "rp-7"),
            ])
        );
        assert_eq!(
            headers_of(&c, false).await,
            expected(&[("walle-replay-id", "rp-7")])
        );
        // A fanned-out output has its own key and says which one it is.
        c.output_index = 2;
        let fanned_key = hex(&c.idempotency_key());
        assert_ne!(fanned_key, key);
        let mut fanned = live;
        fanned.output_index = 2;
        let fanned_of = hex(&fanned.idempotency_key());
        assert_ne!(fanned_of, of);
        assert_eq!(
            headers_of(&c, true).await,
            pairs(&[
                ("walle-idempotency-key", fanned_key.as_str()),
                ("walle-schema-version", "1"),
                ("walle-op", "insert"),
                ("walle-origin", "stream"),
                ("walle-source", "main"),
                ("walle-payload-version", "1"),
                ("walle-pipeline", "hooks"),
                ("walle-partition", "3"),
                ("walle-replay-id", "rp-7"),
                ("walle-replay-epoch", "5"),
                ("walle-replay-of", fanned_of.as_str()),
                ("walle-output-index", "2"),
            ])
        );
    }
}
