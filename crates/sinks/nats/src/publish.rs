//! The publish loop of `at_most_once` and `at_least_once`: JetStream publishes pipelined across
//! keys and stop-and-wait within a key, every ack awaited, one outcome per change under the
//! `BatchOutcome` ordering contract. A key with *k* changes in one batch takes *k* round trips
//! (see [`publish_with`]).

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::{Future, IntoFuture};
use std::time::Duration;

use async_nats::HeaderMap;
use async_nats::jetstream::context::{PublishError, PublishErrorKind};
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::publish::PublishAck;
use async_nats::jetstream::{self, ErrorCode};
use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use opentelemetry::KeyValue;
use tokio::time::Instant;
use walle_core::Change;
use walle_core::sink::{BatchOutcome, Delivery, EARLIER_KEY_FAILED, ErrorClass, SinkError};
use walle_telemetry::NatsMetrics;

use crate::message::{EncodeOptions, encode};
use crate::subject::SubjectTemplate;

/// Reported for changes not published because the delivery fence became invalid first.
pub(crate) const FENCE_LOST: &str =
    "not published: the delivery fence is no longer valid (the partition lease was lost)";

/// Error class of a JetStream publish error (the "Errors" table of the design). Anything not
/// listed is `Retryable`.
pub(crate) fn classify(e: &PublishError) -> ErrorClass {
    if e.kind() == PublishErrorKind::MaxPayloadExceeded {
        return ErrorClass::Fatal;
    }
    match server_code(e) {
        Some(
            // The stream's `max_msg_size`, its header limit: the message can never be stored.
            ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM
            | ErrorCode::STREAM_HEADER_EXCEEDS_MAXIMUM
            // `Nats-Expected-Stream` names another stream than the one binding the subject.
            | ErrorCode::STREAM_NOT_MATCH,
        ) => ErrorClass::Fatal,
        _ => ErrorClass::Retryable,
    }
}

/// The JetStream error code of a server rejection (an ack carrying an error).
fn server_code(e: &PublishError) -> Option<ErrorCode> {
    std::error::Error::source(e)?
        .downcast_ref::<jetstream::Error>()
        .map(jetstream::Error::error_code)
}

/// Whether `e` says the connection is unusable: nothing more of the batch is sent.
fn halts(e: &PublishError) -> bool {
    matches!(
        e.kind(),
        PublishErrorKind::TimedOut | PublishErrorKind::BrokenPipe
    )
}

fn publish_error(subject: &str, e: &PublishError) -> SinkError {
    SinkError {
        class: classify(e),
        message: format!("nats publish to {subject:?}: {e}"),
        status: None,
    }
}

/// Where publishes go: JetStream, or a fake in the unit tests.
pub(crate) trait Publisher: Sync {
    type Ack: Future<Output = Result<PublishAck, PublishError>> + Send;

    /// Send one message; the returned future resolves to its ack.
    fn publish(
        &self,
        subject: String,
        headers: HeaderMap,
        payload: Bytes,
    ) -> impl Future<Output = Result<Self::Ack, PublishError>> + Send;
}

impl Publisher for jetstream::Context {
    type Ack = <jetstream::context::PublishAckFuture as IntoFuture>::IntoFuture;

    async fn publish(
        &self,
        subject: String,
        headers: HeaderMap,
        payload: Bytes,
    ) -> Result<Self::Ack, PublishError> {
        let message = PublishMessage::build().payload(payload).headers(headers);
        Ok(self.send_publish(subject, message).await?.into_future())
    }
}

/// How one batch is published.
#[derive(Clone, Copy)]
pub(crate) struct PublishOptions<'a> {
    pub traceparent: Option<&'a str>,
    /// `Nats-Expected-Stream` on every message.
    pub expected_stream: Option<&'a str>,
    /// The server's `max_payload`.
    pub max_payload: usize,
    /// The most acks outstanding at once.
    pub max_in_flight: usize,
    /// The longest a publish and its ack may take, from the publish on.
    pub ack_timeout: Duration,
    pub metrics: &'a NatsMetrics,
    /// A fenced delivery: its context goes on every message and its fence is checked before each
    /// publish (see [`publish_with`]). `None` for an unfenced `deliver`.
    pub delivery: Option<Delivery<'a>>,
}

/// A sent change waiting for its ack.
struct InFlight<A> {
    index: usize,
    subject: String,
    /// The publish time plus the ack timeout.
    deadline: Instant,
    ack: A,
}

/// What became of one sent change.
struct Settled {
    index: usize,
    outcome: Result<(), SinkError>,
    /// The connection looks unusable: send nothing more.
    halt: bool,
}

async fn settle<A>(pending: InFlight<A>, metrics: &NatsMetrics) -> Settled
where
    A: Future<Output = Result<PublishAck, PublishError>>,
{
    let InFlight {
        index,
        subject,
        deadline,
        ack,
    } = pending;
    let (outcome, halt) = match tokio::time::timeout_at(deadline, ack).await {
        Ok(Ok(ack)) => {
            if ack.duplicate {
                metrics
                    .duplicates
                    .add(1, &[KeyValue::new("stream", ack.stream)]);
            }
            (Ok(()), false)
        }
        Ok(Err(e)) => (Err(publish_error(&subject, &e)), halts(&e)),
        Err(_) => (
            Err(SinkError::retryable(format!(
                "nats publish to {subject:?}: no ack within the ack timeout"
            ))),
            true,
        ),
    };
    Settled {
        index,
        outcome,
        halt,
    }
}

/// Publish every change of `batch` to JetStream and await every ack (see [`publish_with`]).
pub(crate) async fn publish_all(
    js: &jetstream::Context,
    template: &SubjectTemplate,
    batch: &[Change],
    opts: PublishOptions<'_>,
) -> BatchOutcome {
    publish_with(js, template, batch, opts).await
}

/// [`publish_all`] against any [`Publisher`]. Outcomes are in batch order.
///
/// - **Per-key stop-and-wait.** A change is published only after the previous change of its
///   group key was acked `Ok`; changes of different keys are pipelined, at most `max_in_flight`
///   acks outstanding. So a publish lost in a reconnect (async-nats resends what it still had
///   queued on the new connection) is never followed by a stored later change of its key, and
///   per-key order in the stream is exact. The cost: a key with *k* changes in one batch takes
///   *k* round trips.
/// - A change whose encode, publish or ack fails stops its key: its later changes in the batch are
///   not published and are `Retryable` ([`EARLIER_KEY_FAILED`]).
/// - **Fencing.** With `opts.delivery`, each message carries `walle-pipeline`, `walle-partition`,
///   `walle-epoch` (a replayed change: the replay headers, never `walle-epoch`) and its offset, and the fence is checked immediately before each publish. The first invalid
///   answer stops the batch: that change and every change not published yet are `Retryable`
///   ([`FENCE_LOST`]); changes already sent keep their real ack outcomes. Residual: a message
///   already handed to async-nats (its write buffer, or a publish async-nats resends after a
///   reconnect) when the fence turned invalid is not recalled and can still be stored, also after
///   the owner resumed; receivers must still reject by `walle-epoch` or deduplicate by `offset`
///   (`Nats-Msg-Id` deduplicates within the stream's window).
/// - A timed-out publish or ack, or a broken connection, stops the batch: the changes not
///   published yet are `Retryable` without being tried, so a down server costs about one ack
///   timeout per batch.
pub(crate) async fn publish_with<P: Publisher>(
    publisher: &P,
    template: &SubjectTemplate,
    batch: &[Change],
    opts: PublishOptions<'_>,
) -> BatchOutcome {
    let max_in_flight = opts.max_in_flight.max(1);
    let mut run = Run {
        publisher,
        template,
        batch,
        opts,
        keys: batch.iter().map(Change::group_key).collect(),
        outcomes: vec![None; batch.len()],
        busy: HashMap::new(),
        failed: HashSet::new(),
        halted: None,
        fence_lost: false,
    };
    let mut acks = FuturesUnordered::new();

    for index in 0..batch.len() {
        if let Some(queue) = run.busy.get_mut(&run.keys[index]) {
            // Its key waits for an ack: published when that ack is `Ok`.
            queue.push_back(index);
            continue;
        }
        if run.skipped(index) {
            continue;
        }
        while acks.len() >= max_in_flight {
            let settled = acks.next().await.expect("window is not empty");
            if let Some(next) = run.complete(settled).await {
                acks.push(settle(next, opts.metrics));
            }
        }
        // The wait above may have halted the batch or failed this key.
        if run.skipped(index) {
            continue;
        }
        if let Some(sent) = run.dispatch(index).await {
            run.busy.insert(run.keys[index].clone(), VecDeque::new());
            acks.push(settle(sent, opts.metrics));
        }
    }
    while let Some(settled) = acks.next().await {
        if let Some(next) = run.complete(settled).await {
            acks.push(settle(next, opts.metrics));
        }
    }
    run.outcomes
        .into_iter()
        .map(|o| o.expect("every change has an outcome"))
        .collect()
}

/// The state of one [`publish_with`].
struct Run<'a, P> {
    publisher: &'a P,
    template: &'a SubjectTemplate,
    batch: &'a [Change],
    opts: PublishOptions<'a>,
    /// `group_key()` of each change.
    keys: Vec<Bytes>,
    outcomes: Vec<Option<Result<(), SinkError>>>,
    /// Keys with an ack outstanding, each with its later changes waiting for that ack.
    busy: HashMap<Bytes, VecDeque<usize>>,
    /// Keys with a failed change: nothing more of them is published.
    failed: HashSet<Bytes>,
    /// Why nothing more of the batch is published, once the connection looks unusable.
    halted: Option<String>,
    /// The delivery fence was found invalid: nothing more of the batch is published.
    fence_lost: bool,
}

impl<P: Publisher> Run<'_, P> {
    /// Give `index` its outcome without publishing it if its key failed or the batch halted.
    fn skipped(&mut self, index: usize) -> bool {
        let outcome = if self.fence_lost {
            SinkError::retryable(FENCE_LOST)
        } else if self.failed.contains(&self.keys[index]) {
            SinkError::retryable(EARLIER_KEY_FAILED)
        } else if let Some(reason) = &self.halted {
            SinkError::retryable(format!(
                "not sent: an earlier publish of the batch failed ({reason})"
            ))
        } else {
            return false;
        };
        self.outcomes[index] = Some(Err(outcome));
        true
    }

    fn fail(&mut self, index: usize, e: SinkError, halt: bool) {
        self.failed.insert(self.keys[index].clone());
        if halt && self.halted.is_none() {
            self.halted = Some(e.message.clone());
        }
        self.outcomes[index] = Some(Err(e));
    }

    /// Encode and publish `index`; `None` when it failed (its outcome is set).
    async fn dispatch(&mut self, index: usize) -> Option<InFlight<P::Ack>> {
        let fencing = self
            .opts
            .delivery
            .map(|d| d.fencing(index, &self.batch[index]));
        let encoded = match encode(
            self.template,
            &self.batch[index],
            self.opts.traceparent,
            EncodeOptions {
                msg_id: true,
                expected_stream: self.opts.expected_stream,
                reserved_prefix: None,
                max_payload: self.opts.max_payload,
                fencing,
            },
        ) {
            Ok(e) => e,
            Err(e) => {
                self.fail(index, e, false);
                return None;
            }
        };
        if self.opts.delivery.is_some_and(|d| !d.fence.is_valid()) {
            self.fence_lost = true;
            self.fail(index, SinkError::retryable(FENCE_LOST), false);
            return None;
        }
        let deadline = Instant::now() + self.opts.ack_timeout;
        let subject = encoded.subject;
        let sent = tokio::time::timeout_at(
            deadline,
            self.publisher
                .publish(subject.clone(), encoded.headers, encoded.payload),
        )
        .await;
        match sent {
            Ok(Ok(ack)) => Some(InFlight {
                index,
                subject,
                deadline,
                ack,
            }),
            Ok(Err(e)) => {
                self.fail(index, publish_error(&subject, &e), halts(&e));
                None
            }
            Err(_) => {
                let e = SinkError::retryable(format!(
                    "nats publish to {subject:?}: not sent within the ack timeout"
                ));
                self.fail(index, e, true);
                None
            }
        }
    }

    /// Record an ack; on `Ok`, publish the next waiting change of its key and return it.
    async fn complete(&mut self, settled: Settled) -> Option<InFlight<P::Ack>> {
        let key = self.keys[settled.index].clone();
        let mut waiting = self.busy.remove(&key).unwrap_or_default();
        match settled.outcome {
            Ok(()) => self.outcomes[settled.index] = Some(Ok(())),
            Err(e) => self.fail(settled.index, e, settled.halt),
        }
        while let Some(next) = waiting.pop_front() {
            if self.skipped(next) {
                continue;
            }
            if let Some(sent) = self.dispatch(next).await {
                self.busy.insert(key, waiting);
                return Some(sent);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use walle_telemetry::testing::MetricsCapture;
    use walle_testkit::change;

    /// What the fake does with the publish of one idempotency key.
    #[derive(Clone)]
    enum Script {
        Ack {
            duplicate: bool,
        },
        /// A server rejection with this JetStream error code.
        AckError(u64),
        PublishError(PublishErrorKind),
        NoAck,
    }

    fn ack(duplicate: bool) -> PublishAck {
        serde_json::from_value(serde_json::json!({
            "stream": "S", "seq": 1, "duplicate": duplicate
        }))
        .unwrap()
    }

    fn server_error(code: u64) -> PublishError {
        let e: jetstream::Error = serde_json::from_value(serde_json::json!({
            "code": 400, "err_code": code, "description": "rejected"
        }))
        .unwrap();
        PublishError::with_source(PublishErrorKind::Other, e)
    }

    /// Records every publish (by idempotency key) and acks after a yield, as scripted per change.
    #[derive(Default)]
    struct Fake {
        scripts: HashMap<String, Script>,
        published: Mutex<Vec<String>>,
        /// Headers and payload of every publish, in order.
        sent: Mutex<Vec<(HeaderMap, Bytes)>>,
        outstanding: Arc<AtomicUsize>,
        max_outstanding: Arc<AtomicUsize>,
        /// `(true, id)` at each publish, `(false, id)` when its ack resolves.
        events: Arc<Mutex<Vec<(bool, String)>>>,
    }

    impl Fake {
        fn script(&mut self, c: &Change, script: Script) {
            self.scripts.insert(id(c), script);
        }
    }

    /// Decrements the outstanding count when the ack future is done or dropped.
    struct Outstanding(Arc<AtomicUsize>);
    impl Drop for Outstanding {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn id(c: &Change) -> String {
        walle_core::payload::hex(&c.idempotency_key())
    }

    impl Publisher for Fake {
        type Ack = std::pin::Pin<Box<dyn Future<Output = Result<PublishAck, PublishError>> + Send>>;

        async fn publish(
            &self,
            _subject: String,
            headers: HeaderMap,
            payload: Bytes,
        ) -> Result<Self::Ack, PublishError> {
            let id = headers
                .get(walle_core::payload::HEADER_IDEMPOTENCY_KEY)
                .expect("idempotency header")
                .as_str()
                .to_owned();
            let script = self
                .scripts
                .get(&id)
                .cloned()
                .unwrap_or(Script::Ack { duplicate: false });
            if let Script::PublishError(kind) = script {
                return Err(PublishError::new(kind));
            }
            self.sent.lock().unwrap().push((headers, payload));
            self.published.lock().unwrap().push(id.clone());
            self.events.lock().unwrap().push((true, id.clone()));
            let events = self.events.clone();
            let now = self.outstanding.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_outstanding.fetch_max(now, Ordering::SeqCst);
            let guard = Outstanding(self.outstanding.clone());
            Ok(Box::pin(async move {
                let _guard = guard;
                tokio::task::yield_now().await;
                if !matches!(script, Script::NoAck) {
                    events.lock().unwrap().push((false, id));
                }
                match script {
                    Script::Ack { duplicate } => Ok(ack(duplicate)),
                    Script::AckError(code) => Err(server_error(code)),
                    Script::NoAck => std::future::pending().await,
                    Script::PublishError(_) => unreachable!(),
                }
            }))
        }
    }

    async fn run(
        fake: &Fake,
        batch: &[Change],
        max_in_flight: usize,
        metrics: &NatsMetrics,
    ) -> BatchOutcome {
        run_with(fake, batch, max_in_flight, metrics, None).await
    }

    async fn run_with(
        fake: &Fake,
        batch: &[Change],
        max_in_flight: usize,
        metrics: &NatsMetrics,
        delivery: Option<Delivery<'_>>,
    ) -> BatchOutcome {
        let template = SubjectTemplate::parse("cdc.{table}").unwrap();
        publish_with(
            fake,
            &template,
            batch,
            PublishOptions {
                traceparent: None,
                expected_stream: None,
                max_payload: 1 << 20,
                max_in_flight,
                ack_timeout: Duration::from_millis(200),
                metrics,
                delivery,
            },
        )
        .await
    }

    fn metrics() -> (MetricsCapture, NatsMetrics) {
        let capture = MetricsCapture::new();
        let metrics = NatsMetrics::new(&capture.meter());
        (capture, metrics)
    }

    /// Valid for its first `valid` checks, invalid after; counts the checks.
    struct FlipAfter {
        valid: usize,
        checks: AtomicUsize,
    }

    impl walle_core::sink::DeliveryFence for FlipAfter {
        fn is_valid(&self) -> bool {
            self.checks.fetch_add(1, Ordering::SeqCst) < self.valid
        }
    }

    #[tokio::test]
    async fn fence_lost_midway_stops_publishing_the_rest() {
        // Keys 1..=5, all distinct: the fence turns invalid before the third publish.
        let batch: Vec<Change> = (1..=5).map(|i| change("src", i, i as i64)).collect();
        let fake = Fake::default();
        let (_c, m) = metrics();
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
        let got = run_with(&fake, &batch, 4, &m, Some(delivery)).await;
        assert!(got[0].is_ok() && got[1].is_ok(), "{got:?}");
        for o in &got[2..] {
            assert_eq!(o, &Err(SinkError::retryable(FENCE_LOST)));
        }
        assert_eq!(
            *fake.published.lock().unwrap(),
            vec![id(&batch[0]), id(&batch[1])]
        );
        // Not asked again after the first invalid answer.
        assert_eq!(fence.checks.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn fence_lost_also_stops_later_changes_of_a_busy_key() {
        // Keys 1, 1, 1: the fence turns invalid before the second change of key 1.
        let batch: Vec<Change> = (1..=3).map(|i| change("src", i, 1)).collect();
        let fake = Fake::default();
        let (_c, m) = metrics();
        let fence = FlipAfter {
            valid: 1,
            checks: AtomicUsize::new(0),
        };
        let delivery = Delivery {
            pipeline: "p",
            partition: 0,
            epoch: 1,
            offsets: &[1, 2, 3],
            fence: &fence,
        };
        let got = run_with(&fake, &batch, 4, &m, Some(delivery)).await;
        assert!(got[0].is_ok(), "{got:?}");
        for o in &got[1..] {
            assert_eq!(o, &Err(SinkError::retryable(FENCE_LOST)));
        }
        assert_eq!(fake.published.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn invalid_fence_publishes_nothing() {
        let batch: Vec<Change> = (1..=3).map(|i| change("src", i, i as i64)).collect();
        let fake = Fake::default();
        let (_c, m) = metrics();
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
        let got = run_with(&fake, &batch, 4, &m, Some(delivery)).await;
        assert_eq!(got, vec![Err(SinkError::retryable(FENCE_LOST)); 3]);
        assert!(fake.published.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn fenced_messages_carry_headers_and_offsets_unfenced_do_not() {
        let batch: Vec<Change> = (1..=3).map(|i| change("src", i, i as i64)).collect();
        let (_c, m) = metrics();

        let fake = Fake::default();
        let delivery = Delivery {
            pipeline: "p",
            partition: 2,
            epoch: 7,
            // One offset short: the last change has none and must not panic.
            offsets: &[100, 101],
            fence: &walle_core::sink::AlwaysValid,
        };
        let got = run_with(&fake, &batch, 4, &m, Some(delivery)).await;
        assert!(got.iter().all(Result::is_ok), "{got:?}");
        {
            let sent = fake.sent.lock().unwrap();
            let by_id: HashMap<String, &(HeaderMap, Bytes)> = sent
                .iter()
                .map(|s| {
                    (
                        s.0.get("walle-idempotency-key")
                            .unwrap()
                            .as_str()
                            .to_owned(),
                        s,
                    )
                })
                .collect();
            for (i, c) in batch.iter().enumerate() {
                let (headers, payload) = by_id[&id(c)];
                assert_eq!(headers.get("walle-pipeline").unwrap().as_str(), "p");
                assert_eq!(headers.get("walle-partition").unwrap().as_str(), "2");
                assert_eq!(headers.get("walle-epoch").unwrap().as_str(), "7");
                let v: serde_json::Value = serde_json::from_slice(payload).unwrap();
                let want = [100u64, 101].get(i).map(|o| serde_json::json!(*o));
                assert_eq!(v.get("offset").cloned(), want);
            }
        }

        let fake = Fake::default();
        let got = run(&fake, &batch, 4, &m).await;
        assert!(got.iter().all(Result::is_ok), "{got:?}");
        for (headers, payload) in fake.sent.lock().unwrap().iter() {
            assert!(headers.get("walle-pipeline").is_none());
            assert!(headers.get("walle-partition").is_none());
            assert!(headers.get("walle-epoch").is_none());
            let v: serde_json::Value = serde_json::from_slice(payload).unwrap();
            assert!(v.get("offset").is_none());
        }
    }

    #[tokio::test]
    async fn outcomes_in_batch_order() {
        // Keys 1, 2, 3, 4: the second is rejected by the server, the fourth gets no ack.
        let batch: Vec<Change> = (1..=4).map(|i| change("src", i, i as i64)).collect();
        let mut fake = Fake::default();
        fake.script(&batch[1], Script::AckError(10077));
        fake.script(&batch[3], Script::NoAck);
        let (_c, m) = metrics();
        let got = run(&fake, &batch, 2, &m).await;
        assert_eq!(got.len(), 4);
        assert!(got[0].is_ok(), "{got:?}");
        let e = got[1].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.contains("rejected"), "{}", e.message);
        assert!(got[2].is_ok(), "{got:?}");
        let e = got[3].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.contains("no ack"), "{}", e.message);
    }

    #[tokio::test]
    async fn later_change_of_failed_key_is_retryable() {
        // Keys 1, 1, 2, 1: the first change of key 1 is rejected.
        let keys = [1, 1, 2, 1];
        let batch: Vec<Change> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| change("src", i as u64 + 1, *k))
            .collect();
        let mut fake = Fake::default();
        fake.script(&batch[0], Script::AckError(10077));
        let (_c, m) = metrics();
        let got = run(&fake, &batch, 4, &m).await;
        assert_eq!(got[0].as_ref().unwrap_err().class, ErrorClass::Retryable);
        for i in [1, 3] {
            assert_eq!(
                got[i],
                Err(SinkError::retryable(
                    "not delivered: an earlier change of its key failed"
                )),
                "{i}"
            );
        }
        assert!(got[2].is_ok(), "{got:?}");
    }

    #[tokio::test]
    async fn change_failing_encode_stops_its_key_from_being_sent() {
        // Keys 1, 1, 2: the first change of key 1 is routed to a subject that cannot be one.
        let mut batch = vec![
            change("src", 1, 1),
            change("src", 2, 1),
            change("src", 3, 2),
        ];
        batch[0].route = Some(Arc::new(walle_core::Route(
            [(
                "subject".to_owned(),
                walle_core::RouteValue::Text("bad subject".into()),
            )]
            .into(),
        )));
        let fake = Fake::default();
        let (_c, m) = metrics();
        let got = run(&fake, &batch, 4, &m).await;
        assert_eq!(got[0].as_ref().unwrap_err().class, ErrorClass::Fatal);
        assert_eq!(got[1], Err(SinkError::retryable(EARLIER_KEY_FAILED)));
        assert!(got[2].is_ok(), "{got:?}");
        assert_eq!(*fake.published.lock().unwrap(), vec![id(&batch[2])]);
    }

    #[tokio::test]
    async fn next_change_of_a_key_waits_for_its_ack() {
        // Keys 1, 1, 1, 2, 2, 3: plenty of window, so only the per-key rule holds changes back.
        let keys = [1, 1, 1, 2, 2, 3];
        let batch: Vec<Change> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| change("src", i as u64 + 1, *k))
            .collect();
        let fake = Fake::default();
        let (_c, m) = metrics();
        let got = run(&fake, &batch, 64, &m).await;
        assert!(got.iter().all(Result::is_ok), "{got:?}");

        let events = fake.events.lock().unwrap().clone();
        let key_of: HashMap<String, i64> =
            batch.iter().zip(keys).map(|(c, k)| (id(c), k)).collect();
        for key in [1, 2, 3] {
            // Per key: publish, ack, publish, ack, ... in batch order.
            let per_key: Vec<(bool, String)> = events
                .iter()
                .filter(|(_, i)| key_of[i] == key)
                .cloned()
                .collect();
            let expected: Vec<(bool, String)> = batch
                .iter()
                .zip(keys)
                .filter(|(_, k)| *k == key)
                .flat_map(|(c, _)| [(true, id(c)), (false, id(c))])
                .collect();
            assert_eq!(per_key, expected, "key {key}");
        }
        // Other keys are not held back: the first changes of keys 1, 2 and 3 are all published
        // before the first ack.
        let first_ack = events.iter().position(|(sent, _)| !sent).unwrap();
        let sent_before: Vec<&String> = events[..first_ack].iter().map(|(_, i)| i).collect();
        assert_eq!(
            sent_before,
            vec![&id(&batch[0]), &id(&batch[3]), &id(&batch[5])]
        );
    }

    #[tokio::test]
    async fn failed_change_stops_its_key_only() {
        // Keys 1, 2, 1, 2: the first change of key 1 is rejected.
        let batch: Vec<Change> = [1, 2, 1, 2]
            .iter()
            .enumerate()
            .map(|(i, k)| change("src", i as u64 + 1, *k))
            .collect();
        let mut fake = Fake::default();
        fake.script(&batch[0], Script::AckError(10077));
        let (_c, m) = metrics();
        let got = run(&fake, &batch, 8, &m).await;
        assert_eq!(got[0].as_ref().unwrap_err().class, ErrorClass::Retryable);
        assert!(got[1].is_ok(), "{got:?}");
        assert_eq!(got[2], Err(SinkError::retryable(EARLIER_KEY_FAILED)));
        assert!(got[3].is_ok(), "{got:?}");
        // The later change of key 1 was never published.
        let published = fake.published.lock().unwrap().clone();
        assert!(!published.contains(&id(&batch[2])), "{published:?}");
        assert_eq!(published.len(), 3);
    }

    #[tokio::test]
    async fn window_bounds_outstanding_acks() {
        let batch: Vec<Change> = (1..=50).map(|i| change("src", i, (i % 7) as i64)).collect();
        let fake = Fake::default();
        let (_c, m) = metrics();
        let got = run(&fake, &batch, 4, &m).await;
        assert!(got.iter().all(Result::is_ok), "{got:?}");
        assert_eq!(fake.max_outstanding.load(Ordering::SeqCst), 4);
        assert_eq!(fake.published.lock().unwrap().len(), 50);
    }

    #[tokio::test]
    async fn duplicate_ack_is_ok_and_counted() {
        let batch: Vec<Change> = (1..=3).map(|i| change("src", i, i as i64)).collect();
        let mut fake = Fake::default();
        for c in &batch[..2] {
            fake.script(c, Script::Ack { duplicate: true });
        }
        let (capture, m) = metrics();
        let got = run(&fake, &batch, 8, &m).await;
        assert!(got.iter().all(Result::is_ok), "{got:?}");
        let snapshot = capture.collect().await;
        assert_eq!(
            snapshot.counter("walle.nats.duplicates", &[("stream", "S")]),
            Some(2.0)
        );
    }

    #[tokio::test]
    async fn timed_out_ack_stops_the_rest_of_the_batch() {
        // Window 1: the second change is sent only after the first ack timed out.
        let batch: Vec<Change> = (1..=3).map(|i| change("src", i, i as i64)).collect();
        let mut fake = Fake::default();
        fake.script(&batch[0], Script::NoAck);
        let (_c, m) = metrics();
        let got = run(&fake, &batch, 1, &m).await;
        assert!(got[0].as_ref().unwrap_err().message.contains("no ack"));
        for o in &got[1..] {
            let e = o.as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Retryable);
            assert!(e.message.starts_with("not sent:"), "{}", e.message);
        }
        assert_eq!(*fake.published.lock().unwrap(), vec![id(&batch[0])]);
    }

    #[tokio::test]
    async fn publish_error_is_classified() {
        let batch: Vec<Change> = (1..=2).map(|i| change("src", i, i as i64)).collect();
        let mut fake = Fake::default();
        fake.script(
            &batch[0],
            Script::PublishError(PublishErrorKind::MaxPayloadExceeded),
        );
        let (_c, m) = metrics();
        let got = run(&fake, &batch, 4, &m).await;
        assert_eq!(got[0].as_ref().unwrap_err().class, ErrorClass::Fatal);
        assert!(got[1].is_ok(), "{got:?}");
    }

    #[test]
    fn classify_follows_table() {
        use PublishErrorKind as K;
        // Fatal: the message can never be stored, or the subject is bound by another stream.
        assert_eq!(
            classify(&PublishError::new(K::MaxPayloadExceeded)),
            ErrorClass::Fatal
        );
        for code in [10054, 10097, 10060] {
            assert_eq!(classify(&server_error(code)), ErrorClass::Fatal, "{code}");
        }
        // Retryable: no stream (503 no responders), transient or operator-fixable.
        for kind in [
            K::StreamNotFound,
            K::TimedOut,
            K::BrokenPipe,
            K::MaxAckPending,
            K::Other,
        ] {
            assert_eq!(
                classify(&PublishError::new(kind)),
                ErrorClass::Retryable,
                "{kind:?}"
            );
        }
        // Stream full (discard new), JetStream not enabled, storage, too many batches.
        for code in [10077, 10039, 10076, 10047, 10210] {
            assert_eq!(
                classify(&server_error(code)),
                ErrorClass::Retryable,
                "{code}"
            );
        }
    }

    fn replayed(mut c: walle_core::Change) -> walle_core::Change {
        c.replay = Some(std::sync::Arc::new(walle_core::replay::ReplayMark {
            id: walle_core::replay::ReplayId("rp-7".into()),
            epoch: 5,
        }));
        c
    }

    /// Every header of the only message published for `c`, sorted.
    async fn headers_of(c: &Change, fenced: bool) -> Vec<(String, String)> {
        let fake = Fake::default();
        let (_c, m) = metrics();
        let delivery = Delivery {
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offsets: &[41],
            fence: &walle_core::sink::AlwaysValid,
        };
        let delivery = fenced.then_some(delivery);
        let got = run_with(&fake, std::slice::from_ref(c), 1, &m, delivery).await;
        assert!(got[0].is_ok(), "{got:?}");
        let sent = fake.sent.lock().unwrap();
        let mut headers: Vec<(String, String)> = sent[0]
            .0
            .iter()
            .flat_map(|(name, values)| {
                let name = AsRef::<str>::as_ref(name).to_owned();
                values
                    .iter()
                    .map(move |v| (name.clone(), v.as_str().to_owned()))
            })
            .collect();
        headers.sort();
        headers
    }

    fn sorted(list: &[(&str, &str)]) -> Vec<(String, String)> {
        let mut list: Vec<(String, String)> = list
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        list.sort();
        list
    }

    #[tokio::test]
    async fn replay_headers_never_carry_walle_epoch() {
        let live = change("main", 1, 7);
        let c = replayed(live.clone());
        let (key, of) = (id(&c), id(&live));
        let base = |key: &str| {
            vec![
                ("Nats-Msg-Id", key.to_owned()),
                ("walle-idempotency-key", key.to_owned()),
                ("walle-schema-version", "1".to_owned()),
                ("walle-op", "insert".to_owned()),
                ("walle-origin", "stream".to_owned()),
                ("walle-source", "main".to_owned()),
                ("walle-payload-version", "1".to_owned()),
            ]
        };
        let expected = |key: &str, extra: &[(&str, &str)]| {
            let base = base(key);
            let mut list: Vec<(&str, &str)> = base.iter().map(|(k, v)| (*k, v.as_str())).collect();
            list.extend_from_slice(extra);
            sorted(&list)
        };
        let fencing = [("walle-pipeline", "hooks"), ("walle-partition", "3")];
        let replay = [
            ("walle-replay-id", "rp-7"),
            ("walle-replay-epoch", "5"),
            ("walle-replay-of", of.as_str()),
        ];
        assert_eq!(
            headers_of(&c, true).await,
            expected(&key, &[&fencing[..], &replay[..]].concat())
        );
        assert_eq!(headers_of(&c, false).await, expected(&key, &replay));
        assert_eq!(
            headers_of(&live, true).await,
            expected(&of, &[&fencing[..], &[("walle-epoch", "9")]].concat())
        );

        // A fanned-out output has its own key and says which one it is; `walle-replay-of` is
        // the key that output has live.
        let mut fanned = c.clone();
        fanned.output_index = 2;
        let mut live_fanned = live.clone();
        live_fanned.output_index = 2;
        let fanned_of = id(&live_fanned);
        assert_ne!(id(&fanned), key);
        assert_eq!(
            headers_of(&fanned, true).await,
            expected(
                &id(&fanned),
                &[
                    &fencing[..],
                    &[
                        ("walle-replay-id", "rp-7"),
                        ("walle-replay-epoch", "5"),
                        ("walle-replay-of", fanned_of.as_str()),
                        ("walle-output-index", "2"),
                    ],
                ]
                .concat()
            )
        );
    }

    /// `Nats-Msg-Id` follows the replay key: JetStream's duplicate window keeps a replay and
    /// still drops a redelivery of it.
    #[tokio::test]
    async fn replay_msg_id_differs_from_live_and_repeats_on_redelivery() {
        let live = change("main", 1, 7);
        let c = replayed(live.clone());
        let msg_id = |headers: Vec<(String, String)>| {
            headers
                .into_iter()
                .find(|(k, _)| k == "Nats-Msg-Id")
                .expect("msg id")
                .1
        };
        let first = msg_id(headers_of(&c, true).await);
        assert_ne!(first, msg_id(headers_of(&live, true).await));
        assert_eq!(first, msg_id(headers_of(&c, true).await));
    }
}
