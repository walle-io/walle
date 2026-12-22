//! The exactly_once sink: one transactional producer per walle partition. Every transaction also
//! commits the partition's next walle offset (*K*) and transaction sequence (*S*) with
//! `send_offsets_to_transaction`, as consumer group `{group_prefix}{pipeline}-{partition}` on
//! partition 0 of the (empty) offsets topic, with metadata `walle:3:<S>:<epoch>:<log id>` (the
//! writer's lease epoch and the walle log's identity, hyphenated lowercase). `walle:2:<S>:<epoch>`
//! (written before identities were recorded, and by a commit without one) and `walle:1:<S>` (before
//! epochs were recorded) still read, as a commit with no identity. Kafka records that offset
//! atomically with the transaction's records, so a `read_committed` consumer sees a batch exactly
//! when its commit is recorded.
//!
//! Every blocking librdkafka call runs on a blocking thread. A live write that is dropped half way
//! leaves its transaction open, as a crash does: the partition's next session fences it, or the
//! broker times it out. A replay's is aborted (see `AbortOnDrop`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer as _, ConsumerGroupMetadata};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::Producer as _;
use rdkafka::{Offset as KafkaOffset, TopicPartitionList};
use tokio::sync::OnceCell;
use walle_core::Change;
use walle_core::log::{LogId, Offset};
use walle_core::sink::{
    Delivery, ErrorClass, SinkCommit, SinkError, SinkSession, TransactionalSink, TxnOutcome,
};
use walle_telemetry::trace::current_traceparent;

use crate::produce::{FENCE_LOST, KeyOrder, produce_all};
use crate::record::TopicTemplate;
use crate::sink::{Producer, WalleContext, build_producer, drop_off_runtime};
use crate::{KafkaConfig, Transactions};

/// Set on every transactional producer. librdkafka 2.16's default `rebootstrap` decommissions all
/// brokers when every one of them is down; a group coordinator it cached keeps pointing at the
/// decommissioned broker, so the next `send_offsets_to_transaction` waits for it forever, past its
/// own timeout (seen in `eos_kafka_outage_blocks_then_delivers_exactly_once`).
const RECOVERY_STRATEGY: (&str, &str) = ("metadata.recovery.strategy", "none");

/// How long past its own timeout a transactional call may block before walle stops waiting for it
/// and reports the outcome unknown. librdkafka should return by its timeout; this bounds a call
/// that does not (its blocking thread and producer are then left behind).
const STUCK_GRACE: Duration = Duration::from_secs(5);
const STUCK: &str = "kafka transactional call did not return within its timeout; leaving it behind";

/// The commit metadata walle writes: `walle:3:<seq>:<epoch>:<log id>`.
const METADATA_PREFIX_V3: &str = "walle:3:";
/// The earlier commit metadata, `walle:2:<seq>:<epoch>`: read with no log identity. Written only
/// for a commit that has none.
const METADATA_PREFIX_V2: &str = "walle:2:";
/// The earlier commit metadata, `walle:1:<seq>`: read with epoch `0` (unknown).
const METADATA_PREFIX_V1: &str = "walle:1:";

/// Producer-only properties walle sets, left out of the offset-reading consumer and the admin
/// client (librdkafka would warn that it ignores them).
const PRODUCER_ONLY: &[&str] = &[
    "acks",
    "batch.num.messages",
    "batch.size",
    "compression.codec",
    "compression.level",
    "enable.idempotence",
    "linger.ms",
    "message.timeout.ms",
    "partitioner",
    "queue.buffering.max.kbytes",
    "queue.buffering.max.messages",
    "request.timeout.ms",
    "transaction.timeout.ms",
    "transactional.id",
];

/// The exactly_once Kafka sink of one pipeline (see the module docs).
pub struct KafkaTransactionalSink {
    pipeline: String,
    config: KafkaConfig,
    transactions: Transactions,
    template: Arc<TopicTemplate>,
    /// How long one change may wait for room in the local queue (`message_timeout_ms`).
    queue_full_timeout: Duration,
    /// `transactions.timeout_ms`: the bound of every transactional call and of one `write`.
    timeout: Duration,
    /// Properties of the offset-reading consumer and the admin client.
    client_props: BTreeMap<String, String>,
    /// Set once the offsets topic is known to exist; an error leaves it unset for the next open.
    offsets_topic_ready: OnceCell<()>,
}

impl KafkaTransactionalSink {
    /// Validate `config` for `pipeline` and parse the topic template. Invalid config is `Fatal`.
    /// No broker is contacted.
    pub fn new(pipeline: &str, config: KafkaConfig) -> Result<KafkaTransactionalSink, SinkError> {
        let props = config.transactional_properties(pipeline, 0)?;
        let template = TopicTemplate::parse(&config.topic)?;
        let transactions = config.transactions();
        let client_props = props
            .into_iter()
            .filter(|(k, _)| !PRODUCER_ONLY.contains(&k.as_str()))
            .collect();
        Ok(KafkaTransactionalSink {
            pipeline: pipeline.to_owned(),
            queue_full_timeout: Duration::from_millis(config.message_timeout_ms),
            timeout: Duration::from_millis(transactions.timeout_ms),
            config,
            transactions,
            template: Arc::new(template),
            client_props,
            offsets_topic_ready: OnceCell::new(),
        })
    }

    /// [`open`](TransactionalSink::open), returning the concrete session.
    pub async fn open_session(
        &self,
        partition: u32,
    ) -> Result<(KafkaSession, Option<SinkCommit>), SinkError> {
        self.offsets_topic_ready
            .get_or_try_init(|| self.ensure_offsets_topic())
            .await?;

        // Fence every earlier producer of this partition; the broker aborts its open transaction
        // or completes its prepared commit before `init_transactions` returns.
        let mut props = self
            .config
            .transactional_properties(&self.pipeline, partition)?;
        props.insert(RECOVERY_STRATEGY.0.into(), RECOVERY_STRATEGY.1.into());
        let id = props["transactional.id"].clone();
        let producer = Arc::new(build_producer(&props)?);
        let timeout = self.timeout;
        let init = blocking_within(timeout + STUCK_GRACE, {
            let producer = Arc::clone(&producer);
            move || producer.init_transactions(timeout)
        })
        .await;
        let Some(init) = init else {
            tracing::error!(transactional_id = %id, "{STUCK}: init_transactions");
            drop_off_runtime(producer);
            return Err(SinkError::retryable(format!(
                "kafka init_transactions of transactional.id {id:?} did not return within \
                 {timeout:?}"
            )));
        };
        if let Err(e) = init {
            drop_off_runtime(producer);
            return Err(init_error(&id, &e));
        }

        let group = format!(
            "{}{}-{partition}",
            self.transactions.group_prefix, self.pipeline
        );
        let (cgm, committed) = match self.read_committed(&group).await {
            Ok(read) => read,
            Err(e) => {
                drop_off_runtime(producer);
                return Err(e);
            }
        };
        tracing::debug!(
            pipeline = %self.pipeline,
            partition,
            transactional_id = %id,
            ?committed,
            "kafka transactional session open"
        );
        let session = KafkaSession {
            id,
            producer: Some(producer),
            cgm: Arc::new(cgm),
            offsets_topic: self.transactions.offsets_topic.clone(),
            template: Arc::clone(&self.template),
            queue_full_timeout: self.queue_full_timeout,
            timeout: self.timeout,
            dead: false,
        };
        Ok((session, committed))
    }

    fn client_config(&self) -> ClientConfig {
        let mut config = ClientConfig::new();
        for (k, v) in &self.client_props {
            config.set(k, v);
        }
        config
    }

    /// Create the offsets topic if missing (`create_offsets_topic`), or check that it exists.
    async fn ensure_offsets_topic(&self) -> Result<(), SinkError> {
        let topic = self.transactions.offsets_topic.clone();
        let timeout = self.timeout;
        if !self.transactions.create_offsets_topic {
            let mut config = self.client_config();
            config.set("allow.auto.create.topics", "false");
            return blocking(move || {
                let consumer: BaseConsumer<WalleContext> = config
                    .create_with_context(WalleContext)
                    .map_err(|e| SinkError::fatal(format!("kafka consumer: {e}")))?;
                let metadata = consumer
                    .fetch_metadata(Some(&topic), timeout)
                    .map_err(|e| {
                        SinkError::retryable(format!("kafka metadata of {topic:?}: {e}"))
                    })?;
                let error = metadata
                    .topics()
                    .iter()
                    .find(|t| t.name() == topic)
                    .map(|t| t.error().map(RDKafkaErrorCode::from));
                match error {
                    Some(None) => Ok(()),
                    None | Some(Some(RDKafkaErrorCode::UnknownTopicOrPartition)) => {
                        Err(SinkError::fatal(format!(
                            "offsets topic {topic:?} does not exist and \
                             transactions.create_offsets_topic is false"
                        )))
                    }
                    Some(Some(code)) => Err(SinkError {
                        class: admin_class(code),
                        message: format!("kafka metadata of {topic:?}: {code}"),
                        status: None,
                    }),
                }
            })
            .await;
        }

        let admin: AdminClient<WalleContext> = self
            .client_config()
            .create_with_context(WalleContext)
            .map_err(|e| SinkError::fatal(format!("kafka admin client: {e}")))?;
        let options = AdminOptions::new()
            .request_timeout(Some(timeout))
            .operation_timeout(Some(timeout));
        // One partition and the broker's default replication factor.
        let new = NewTopic::new(&topic, 1, TopicReplication::Fixed(-1));
        let results = admin.create_topics([&new], &options).await;
        drop_off_runtime(admin);
        let results = results.map_err(|e| {
            SinkError::retryable(format!("kafka create offsets topic {topic:?}: {e}"))
        })?;
        for result in results {
            match result {
                Ok(_) => tracing::info!(topic = %topic, "created the kafka offsets topic"),
                Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((_, code)) => {
                    return Err(SinkError {
                        class: admin_class(code),
                        message: format!("kafka create offsets topic {topic:?}: {code}"),
                        status: None,
                    });
                }
            }
        }
        Ok(())
    }

    /// The group metadata of `group` (for `send_offsets_to_transaction`) and what it committed on
    /// the offsets topic.
    async fn read_committed(
        &self,
        group: &str,
    ) -> Result<(ConsumerGroupMetadata, Option<SinkCommit>), SinkError> {
        let mut config = self.client_config();
        config
            .set("group.id", group)
            // The offset fetch then requires stable offsets: none pending in a transaction.
            .set("isolation.level", "read_committed")
            .set("enable.auto.commit", "false");
        let topic = self.transactions.offsets_topic.clone();
        let timeout = self.timeout;
        let group = group.to_owned();
        blocking(move || {
            let consumer: BaseConsumer<WalleContext> = config
                .create_with_context(WalleContext)
                .map_err(|e| SinkError::fatal(format!("kafka consumer: {e}")))?;
            let cgm = consumer.group_metadata().ok_or_else(|| {
                SinkError::fatal(format!("kafka consumer group {group:?}: no group metadata"))
            })?;
            // A fresh broker answers `NotCoordinator` or `CoordinatorLoadInProgress` while it
            // loads the group coordinator; retryable errors are retried within `timeout`.
            let deadline = Instant::now() + timeout;
            let committed = loop {
                let fetched = fetch_committed(&consumer, &topic, &group, left(deadline));
                match fetched {
                    Err(e) if e.class == ErrorClass::Retryable && Instant::now() < deadline => {
                        tracing::debug!(error = %e.message, "kafka committed offsets: retrying");
                        std::thread::sleep(Duration::from_millis(100));
                    }
                    other => break other?,
                }
            };
            // The consumer is closed here, on the blocking thread.
            Ok((cgm, committed))
        })
        .await
    }
}

#[async_trait]
impl TransactionalSink for KafkaTransactionalSink {
    fn kind(&self) -> &'static str {
        "kafka"
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        let (session, committed) = self.open_session(partition).await?;
        Ok((Box::new(session), committed))
    }
}

/// One committed-offset fetch of partition 0 of `topic` for `group` (blocking).
fn fetch_committed(
    consumer: &BaseConsumer<WalleContext>,
    topic: &str,
    group: &str,
    timeout: Duration,
) -> Result<Option<SinkCommit>, SinkError> {
    let mut wanted = TopicPartitionList::new();
    wanted.add_partition(topic, 0);
    let offsets = consumer
        .committed_offsets(wanted, timeout)
        .map_err(|e| fetch_error(group, &e))?;
    match offsets.find_partition(topic, 0) {
        None => Ok(None),
        Some(entry) => {
            entry.error().map_err(|e| fetch_error(group, &e))?;
            parse_committed(group, entry.offset(), entry.metadata())
        }
    }
}

/// Error class of a failed topic creation or metadata lookup.
fn admin_class(code: RDKafkaErrorCode) -> ErrorClass {
    use RDKafkaErrorCode as C;
    match code {
        C::TopicAuthorizationFailed
        | C::ClusterAuthorizationFailed
        | C::PolicyViolation
        | C::InvalidTopic
        | C::InvalidPartitions
        | C::InvalidReplicationFactor
        | C::InvalidConfig => ErrorClass::Fatal,
        _ => ErrorClass::Retryable,
    }
}

/// A failed committed-offset fetch: retryable unless the group is not ours to read.
fn fetch_error(group: &str, e: &KafkaError) -> SinkError {
    let message = format!("kafka committed offsets of consumer group {group:?}: {e}");
    match e.rdkafka_error_code() {
        Some(RDKafkaErrorCode::GroupAuthorizationFailed) => SinkError::fatal(message),
        // Includes `UnstableOffsetCommit`: a transaction holding offsets is still completing.
        _ => SinkError::retryable(message),
    }
}

/// The commit walle recorded for `group`, `None` if nothing is committed. Metadata
/// `walle:3:<seq>:<epoch>:<log id>` carries the writer's lease epoch and the log identity;
/// `walle:2:<seq>:<epoch>` reads with no identity; `walle:1:<seq>` reads as epoch `0` (unknown) and
/// no identity.
fn parse_committed(
    group: &str,
    offset: KafkaOffset,
    metadata: &str,
) -> Result<Option<SinkCommit>, SinkError> {
    if offset == KafkaOffset::Invalid {
        return Ok(None);
    }
    let number = |s: &str| s.parse::<u64>().ok();
    let written = if let Some(rest) = metadata.strip_prefix(METADATA_PREFIX_V3) {
        let mut parts = rest.splitn(3, ':');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(seq), Some(epoch), Some(id)) => (|| {
                Some((
                    number(seq)?,
                    number(epoch)?,
                    Some(id.parse::<LogId>().ok()?),
                ))
            })(),
            _ => None,
        }
    } else if let Some(rest) = metadata.strip_prefix(METADATA_PREFIX_V2) {
        rest.split_once(':')
            .and_then(|(seq, epoch)| Some((number(seq)?, number(epoch)?, None)))
    } else {
        metadata
            .strip_prefix(METADATA_PREFIX_V1)
            .and_then(number)
            .map(|seq| (seq, 0, None))
    };
    match (offset, written) {
        (KafkaOffset::Offset(next), Some((seq, epoch, log))) if next >= 0 => Ok(Some(SinkCommit {
            next: Offset(next.unsigned_abs()),
            seq,
            epoch,
            log,
        })),
        _ => Err(SinkError::fatal(format!(
            "consumer group {group:?} holds offsets walle did not write (metadata {metadata:?}); \
             use another transactions.group_prefix or delete the group"
        ))),
    }
}

/// Run a blocking librdkafka call on a blocking thread. A panic there is resumed here.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(f).await {
        Ok(v) => v,
        Err(e) => match e.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(e) => panic!("kafka blocking call did not finish: {e}"),
        },
    }
}

/// Run a transactional librdkafka call on its own detached thread and wait at most `limit` for
/// it; `None` if it did not return by then. An abandoned call keeps running on that thread, which
/// does not belong to the tokio runtime, so it never holds up runtime shutdown (a `spawn_blocking`
/// task would: dropping a runtime waits for its blocking tasks). A panic there is resumed here.
async fn blocking_within<T: Send + 'static>(
    limit: Duration,
    f: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("walle-kafka-txn".into())
        .spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
            // The receiver is gone if the caller stopped waiting.
            let _ = tx.send(result);
        })
        .expect("spawn a kafka transactional call thread");
    match tokio::time::timeout(limit, rx).await {
        Ok(Ok(Ok(v))) => Some(v),
        Ok(Ok(Err(panic))) => std::panic::resume_unwind(panic),
        Ok(Err(_)) => unreachable!("the call thread always sends its result"),
        Err(_) => None,
    }
}

/// A failed `init_transactions` of `id`: an authorization failure or another non-retriable error
/// needs an operator (`Fatal`); anything else is retried.
fn init_error(id: &str, e: &KafkaError) -> SinkError {
    if e.rdkafka_error_code() == Some(RDKafkaErrorCode::TransactionalIdAuthorizationFailed) {
        return SinkError::fatal(format!(
            "kafka init_transactions: not authorized to use transactional.id {id:?}; grant the \
             client's principal WRITE and DESCRIBE on that transactional id in the cluster's \
             ACLs: {e}"
        ));
    }
    let message = format!("kafka init_transactions of transactional.id {id:?}: {e}");
    match e {
        KafkaError::Transaction(err) if !err.is_retriable() => SinkError::fatal(message),
        _ => SinkError::retryable(message),
    }
}

/// A transactional call of `id` at `step` was refused as not authorized (the ACLs changed while
/// the session was open). Its outcome is reported unknown: the session is not used again, and
/// the reopen then fails `Fatal` at `init_transactions`.
fn unauthorized(id: &str, step: &str, e: &KafkaError) -> TxnOutcome {
    TxnOutcome::Unknown(SinkError::retryable(format!(
        "kafka {step}: not authorized to use transactional.id {id:?} (check the client's ACLs \
         on that transactional id): {e}; transaction outcome unknown"
    )))
}

/// What a failed transactional call means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxnError {
    /// A newer producer owns the transactional.id.
    Fenced,
    /// The client may not use the transactional.id (`TransactionalIdAuthorizationFailed`): an
    /// ACL problem, not fencing.
    Unauthorized,
    /// The call may be repeated.
    Retriable,
    /// The transaction must be aborted; the producer stays usable.
    Abortable,
    /// The producer is unusable.
    Fatal,
    Other,
}

fn txn_error(e: &KafkaError) -> TxnError {
    use RDKafkaErrorCode as C;
    match e.rdkafka_error_code() {
        Some(C::Fenced | C::ProducerFenced | C::InvalidProducerEpoch) => return TxnError::Fenced,
        Some(C::TransactionalIdAuthorizationFailed) => return TxnError::Unauthorized,
        _ => {}
    }
    match e {
        KafkaError::Transaction(err) if err.is_retriable() => TxnError::Retriable,
        KafkaError::Transaction(err) if err.txn_requires_abort() => TxnError::Abortable,
        KafkaError::Transaction(err) if err.is_fatal() => TxnError::Fatal,
        _ => TxnError::Other,
    }
}

/// The metadata of a commit: `walle:3:<seq>:<epoch>:<log id>`, or `walle:2:<seq>:<epoch>` when the
/// commit has no log identity (the worker always has one; the old format keeps a bare commit
/// unambiguous and lets tests seed pre-upgrade positions).
fn metadata_for_commit(commit: &SinkCommit) -> String {
    let (seq, epoch) = (commit.seq, commit.epoch);
    match commit.log {
        Some(log) => format!("{METADATA_PREFIX_V3}{seq}:{epoch}:{log}"),
        None => format!("{METADATA_PREFIX_V2}{seq}:{epoch}"),
    }
}

/// The offsets one transaction commits: `next` (*K*) with the commit's metadata (see
/// [`metadata_for_commit`]) on partition 0 of `topic`.
fn commit_offsets(
    topic: &str,
    next: i64,
    commit: &SinkCommit,
) -> Result<TopicPartitionList, KafkaError> {
    let mut offsets = TopicPartitionList::new();
    let mut entry = offsets.add_partition(topic, 0);
    entry.set_offset(KafkaOffset::Offset(next))?;
    entry.set_metadata(metadata_for_commit(commit));
    Ok(offsets)
}

/// The time left until `deadline`, at least 1 ms (librdkafka reads 0 as "do not wait").
fn left(deadline: Instant) -> Duration {
    deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(1))
}

/// An open session of one walle partition: its transactional producer, fencing every older one.
pub struct KafkaSession {
    /// The producer's `transactional.id`.
    id: String,
    /// Always `Some` until dropped.
    producer: Option<Arc<Producer>>,
    cgm: Arc<ConsumerGroupMetadata>,
    offsets_topic: String,
    template: Arc<TopicTemplate>,
    queue_full_timeout: Duration,
    timeout: Duration,
    /// Set after `Fenced`, `Unknown` or a dropped write: the producer's transaction state is not
    /// to be trusted, so every later write returns `Unknown` without calling Kafka.
    dead: bool,
}

impl KafkaSession {
    fn producer(&self) -> Arc<Producer> {
        Arc::clone(self.producer.as_ref().expect("producer until drop"))
    }

    fn fenced(&self, step: &str, e: &KafkaError) -> TxnOutcome {
        TxnOutcome::Fenced(format!(
            "kafka {step}: transactional.id {:?} is owned by a newer producer: {e}",
            self.id
        ))
    }

    fn unknown(&self, step: &str, e: &KafkaError) -> TxnOutcome {
        TxnOutcome::Unknown(SinkError::retryable(format!(
            "kafka {step} of transactional.id {:?}: {e}; transaction outcome unknown",
            self.id
        )))
    }

    /// A call that did not return: its outcome is unknown and the session must not be used again.
    fn stuck(&self, step: &str) -> TxnOutcome {
        tracing::error!(transactional_id = %self.id, "{STUCK}: {step}");
        TxnOutcome::Unknown(SinkError::retryable(format!(
            "kafka {step} of transactional.id {:?} did not return within its timeout; \
             transaction outcome unknown",
            self.id
        )))
    }

    /// Abort the open transaction: `Ok` if aborted, else the outcome to return.
    async fn abort(&self, deadline: Instant) -> Result<(), TxnOutcome> {
        let producer = self.producer();
        let timeout = left(deadline);
        let aborted = blocking_within(timeout + STUCK_GRACE, move || {
            producer.abort_transaction(timeout)
        })
        .await;
        match aborted {
            None => Err(self.stuck("abort_transaction")),
            Some(Ok(())) => Ok(()),
            Some(Err(e)) if txn_error(&e) == TxnError::Fenced => {
                Err(self.fenced("abort_transaction", &e))
            }
            Some(Err(e)) if txn_error(&e) == TxnError::Unauthorized => {
                Err(unauthorized(&self.id, "abort_transaction", &e))
            }
            Some(Err(e)) => Err(self.unknown("abort_transaction", &e)),
        }
    }

    /// Abort, then `Retry` with `error`; or the abort's own failure.
    async fn abort_then_retry(&self, deadline: Instant, error: SinkError) -> TxnOutcome {
        match self.abort(deadline).await {
            Ok(()) => TxnOutcome::Retry(error),
            Err(outcome) => outcome,
        }
    }

    /// Map a failed `begin_transaction` or `send_offsets_to_transaction`.
    async fn failed(&self, step: &str, e: KafkaError, deadline: Instant) -> TxnOutcome {
        let retry = || SinkError::retryable(format!("kafka {step}: {e}; transaction aborted"));
        match (txn_error(&e), step) {
            (TxnError::Fenced, _) => self.fenced(step, &e),
            (TxnError::Unauthorized, _) => unauthorized(&self.id, step, &e),
            (TxnError::Abortable, _) => self.abort_then_retry(deadline, retry()).await,
            (TxnError::Fatal, _) => self.unknown(step, &e),
            (_, SEND_OFFSETS) => self.abort_then_retry(deadline, retry()).await,
            // `begin_transaction` is local: anything else is a producer state walle does not
            // expect, and a reopen builds a fresh producer.
            _ => self.unknown(step, &e),
        }
    }

    /// One transaction: `batch` plus `commit` (see the module docs).
    async fn transaction(
        &self,
        batch: &[Change],
        commit: SinkCommit,
        delivery: Option<Delivery<'_>>,
    ) -> TxnOutcome {
        let deadline = Instant::now() + self.timeout;
        let Ok(next) = i64::try_from(commit.next.0) else {
            return TxnOutcome::Retry(SinkError::fatal(format!(
                "walle offset {} does not fit a kafka offset",
                commit.next.0
            )));
        };
        let producer = self.producer();
        let p = Arc::clone(&producer);
        match blocking_within(STUCK_GRACE, move || p.begin_transaction()).await {
            None => return self.stuck(BEGIN),
            Some(Err(e)) => return self.failed(BEGIN, e, deadline).await,
            Some(Ok(())) => {}
        }

        // Delivery reports are bounded by `message_timeout_ms`, but librdkafka holds back records
        // of partitions it could not yet add to the transaction (coordinator down) past it; the
        // transaction deadline bounds the wait. Aborting purges what is still queued.
        let produced = tokio::time::timeout(
            left(deadline),
            produce_all(
                &*producer,
                &self.template,
                batch,
                current_traceparent().as_deref(),
                self.queue_full_timeout,
                delivery,
                KeyOrder::Pipelined,
            ),
        )
        .await;
        let Ok(outcomes) = produced else {
            let error = SinkError::retryable(format!(
                "kafka produce: delivery reports not received within transactions.timeout_ms \
                 ({:?})",
                self.timeout
            ));
            return self.abort_then_retry(deadline, error).await;
        };
        if let Some(first) = outcomes.iter().find_map(|o| o.as_ref().err()).cloned() {
            // A lost fence wins over rejections: this worker no longer owns the partition, so it
            // must not have changes dropped; the new owner meets a fatal record again itself.
            if let Some(d) = delivery
                && !d.fence.is_valid()
            {
                let lost = outcomes
                    .iter()
                    .find_map(|o| o.as_ref().err().filter(|e| e.message == FENCE_LOST))
                    .cloned()
                    .unwrap_or_else(|| SinkError::retryable(FENCE_LOST));
                return self.abort_then_retry(deadline, lost).await;
            }
            let rejected: Vec<(usize, SinkError)> = outcomes
                .into_iter()
                .enumerate()
                .filter_map(|(i, o)| match o {
                    Err(e) if e.class == ErrorClass::Fatal => Some((i, e)),
                    _ => None,
                })
                .collect();
            return match self.abort(deadline).await {
                Err(outcome) => outcome,
                Ok(()) if rejected.is_empty() => TxnOutcome::Retry(first),
                Ok(()) => TxnOutcome::Rejected(rejected),
            };
        }

        let offsets = match commit_offsets(&self.offsets_topic, next, &commit) {
            Ok(offsets) => offsets,
            Err(e) => {
                let error = SinkError::fatal(format!("kafka commit offsets: {e}"));
                return self.abort_then_retry(deadline, error).await;
            }
        };
        let (p, cgm, timeout) = (Arc::clone(&producer), Arc::clone(&self.cgm), left(deadline));
        let sent = blocking_within(timeout + STUCK_GRACE, move || {
            p.send_offsets_to_transaction(&offsets, &cgm, timeout)
        })
        .await;
        match sent {
            None => return self.stuck(SEND_OFFSETS),
            Some(Err(e)) => return self.failed(SEND_OFFSETS, e, deadline).await,
            Some(Ok(())) => {}
        }

        loop {
            let (p, timeout) = (Arc::clone(&producer), left(deadline));
            let committed =
                blocking_within(timeout + STUCK_GRACE, move || p.commit_transaction(timeout)).await;
            let e = match committed {
                None => return self.stuck(COMMIT),
                Some(Ok(())) => return TxnOutcome::Committed,
                Some(Err(e)) => e,
            };
            match txn_error(&e) {
                TxnError::Fenced => return self.fenced(COMMIT, &e),
                TxnError::Unauthorized => return unauthorized(&self.id, COMMIT, &e),
                TxnError::Retriable if Instant::now() < deadline => {
                    tracing::debug!(error = %e, "kafka commit_transaction: retrying");
                    tokio::time::sleep(Duration::from_millis(100).min(left(deadline))).await;
                }
                TxnError::Abortable => {
                    let error =
                        SinkError::retryable(format!("kafka {COMMIT}: {e}; transaction aborted"));
                    return self.abort_then_retry(deadline, error).await;
                }
                // Retries exhausted, a fatal producer, or anything else: the commit may or may
                // not have happened.
                _ => return self.unknown(COMMIT, &e),
            }
        }
    }

    /// Begin a transaction, produce `batch` and flush it, then return without committing or
    /// aborting: the records are on the broker inside an open transaction, as after a crash.
    #[cfg(feature = "testing")]
    pub async fn produce_without_commit_for_test(
        &mut self,
        batch: &[Change],
    ) -> walle_core::sink::BatchOutcome {
        let producer = self.producer();
        let p = Arc::clone(&producer);
        if let Err(e) = blocking(move || p.begin_transaction()).await {
            return vec![Err(SinkError::retryable(e.to_string())); batch.len()];
        }
        let outcomes = produce_all(
            &*producer,
            &self.template,
            batch,
            None,
            self.queue_full_timeout,
            None,
            KeyOrder::Pipelined,
        )
        .await;
        let timeout = self.timeout;
        if let Err(e) = blocking(move || producer.flush(timeout)).await {
            return vec![Err(SinkError::retryable(e.to_string())); batch.len()];
        }
        outcomes
    }
}

const BEGIN: &str = "begin_transaction";
const SEND_OFFSETS: &str = "send_offsets_to_transaction";
const COMMIT: &str = "commit_transaction";

#[async_trait]
impl SinkSession for KafkaSession {
    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome {
        self.write_with(batch, commit, None).await
    }

    /// Like `write`, but the records carry `walle-pipeline`, `walle-partition`, `walle-epoch`
    /// (a replayed change: the replay headers instead) and their `offset` (the same shape as
    /// at_least_once), and the fence is checked before each produce. A lost fence leaves the rest
    /// of the batch unproduced, so the transaction is aborted and `Retry` is returned: nothing
    /// becomes visible. `Retry` wins over `Rejected`: when the fence is invalid at the end of a
    /// failed batch, even a record that failed fatally earlier is not reported, since a worker that
    /// lost its partition must not drop changes; the new owner meets the record again and rejects
    /// it itself.
    async fn write_fenced(
        &mut self,
        batch: &[Change],
        delivery: Delivery<'_>,
        commit: SinkCommit,
    ) -> TxnOutcome {
        self.write_with(batch, commit, Some(delivery)).await
    }
}

impl KafkaSession {
    async fn write_with(
        &mut self,
        batch: &[Change],
        commit: SinkCommit,
        delivery: Option<Delivery<'_>>,
    ) -> TxnOutcome {
        if self.dead {
            return TxnOutcome::Unknown(SinkError::retryable("session closed"));
        }
        let dropped = AbortOnDrop {
            producer: is_replayed(batch).then(|| self.producer()),
            id: &self.id,
            timeout: self.timeout,
            delivery,
        };
        // Until it has ended: a dropped write leaves the producer in a transaction, or being
        // aborted, so nothing may be written behind it.
        self.dead = true;
        let outcome = self.transaction(batch, commit, delivery).await;
        dropped.disarm();
        self.dead = matches!(outcome, TxnOutcome::Fenced(_) | TxnOutcome::Unknown(_));
        outcome
    }
}

/// Whether `batch` is a replay's. An empty one has no record that could hold consumers back, so it
/// does not matter whose it is.
fn is_replayed(batch: &[Change]) -> bool {
    batch.iter().any(|change| change.replay.is_some())
}

/// Aborts the open transaction of a replay's write whose future is dropped before it ended (the
/// replay was cancelled), on a thread of its own. Nothing resumes a cancelled replay, so no newer
/// session would fence the transaction: it would stay open until the broker times it out
/// ([`Transactions::timeout_ms`]), and `read_committed` consumers would wait that long to read
/// anything written after it, live deliveries included.
///
/// Never for a live write: its pipeline goes on, and the next session fences what it left.
///
/// It can neither lose nor repeat a change. The transaction holds the records and the partition's
/// position, so an abort takes back both, and the dropped worker heard of no commit; the next
/// session reads the position and starts there. A transaction that has committed, or that a newer
/// session took over, cannot be aborted.
///
/// Without a valid delivery fence it does nothing: the partition's new owner aborts the
/// transaction when it opens. A commit that is under way is not disturbed.
struct AbortOnDrop<'a> {
    /// `None` for a live write, and once the write has ended.
    producer: Option<Arc<Producer>>,
    /// The producer's `transactional.id`.
    id: &'a str,
    timeout: Duration,
    delivery: Option<Delivery<'a>>,
}

impl AbortOnDrop<'_> {
    fn disarm(mut self) {
        self.producer = None;
    }
}

impl Drop for AbortOnDrop<'_> {
    fn drop(&mut self) {
        let Some(producer) = self.producer.take() else {
            return;
        };
        if self.delivery.is_some_and(|d| !d.fence.is_valid()) {
            return;
        }
        let deadline = Instant::now() + self.timeout;
        let id = self.id.to_owned();
        let spawned = std::thread::Builder::new()
            .name("walle-kafka-abort".into())
            .spawn(move || {
                while let Err(e) = producer.abort_transaction(left(deadline)) {
                    // The dropped write's own call (a commit, say) may still be running.
                    let again = matches!(
                        e.rdkafka_error_code(),
                        Some(RDKafkaErrorCode::PreviousInProgress | RDKafkaErrorCode::Conflict)
                    ) || txn_error(&e) == TxnError::Retriable;
                    if !again || Instant::now() >= deadline {
                        if abort_unneeded(&e) {
                            tracing::debug!(error = %e, "kafka: no abort of a dropped write");
                        } else {
                            tracing::warn!(
                                transactional_id = id,
                                error = %e,
                                "kafka: the transaction of a dropped replay write could not be \
                                 aborted; read_committed consumers of its topics wait until the \
                                 broker times it out (transactions.timeout_ms)"
                            );
                        }
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            });
        if let Err(error) = spawned {
            tracing::warn!(
                transactional_id = self.id,
                %error,
                "kafka: cannot abort the transaction of a dropped replay write"
            );
        }
    }
}

/// Whether an abort that failed with `e` leaves no transaction of this producer open: there was
/// none (the write had not begun it, or its commit has ended), or a newer session fenced it.
fn abort_unneeded(e: &KafkaError) -> bool {
    e.rdkafka_error_code() == Some(RDKafkaErrorCode::State) || txn_error(e) == TxnError::Fenced
}

impl Drop for KafkaSession {
    fn drop(&mut self) {
        if let Some(producer) = self.producer.take() {
            drop_off_runtime(producer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn committed_offset_parses() {
        assert_eq!(parse_committed("g", KafkaOffset::Invalid, ""), Ok(None));
        assert_eq!(
            parse_committed("g", KafkaOffset::Offset(9), "walle:2:2:1700000000123"),
            Ok(Some(SinkCommit {
                next: Offset(9),
                seq: 2,
                epoch: 1_700_000_000_123,
                log: None
            }))
        );
        // The earlier format: the epoch is unknown.
        assert_eq!(
            parse_committed("g", KafkaOffset::Offset(9), "walle:1:2"),
            Ok(Some(SinkCommit {
                next: Offset(9),
                seq: 2,
                epoch: 0,
                log: None
            }))
        );
        for (offset, metadata) in [
            (KafkaOffset::Offset(5), "x"),
            (KafkaOffset::Offset(5), ""),
            (KafkaOffset::Offset(5), "walle:2:1"),
            (KafkaOffset::Offset(5), "walle:2:1:"),
            (KafkaOffset::Offset(5), "walle:2::7"),
            (KafkaOffset::Offset(5), "walle:2:1:7:8"),
            (KafkaOffset::Offset(5), "walle:2:1:-7"),
            (KafkaOffset::Offset(5), "walle:1:1:7"),
            (KafkaOffset::Offset(5), "walle:3:1:7"),
            (KafkaOffset::Offset(5), "walle:4:1:7:x"),
            (KafkaOffset::Offset(5), "walle:1:-1"),
            (KafkaOffset::Offset(5), "walle:1:"),
            (KafkaOffset::Beginning, "walle:1:1"),
            (KafkaOffset::Beginning, "walle:2:1:7"),
        ] {
            let err = parse_committed("walle-p-0", offset, metadata).unwrap_err();
            assert_eq!(err.class, ErrorClass::Fatal);
            assert_eq!(
                err.message,
                format!(
                    "consumer group \"walle-p-0\" holds offsets walle did not write (metadata \
                     {metadata:?}); use another transactions.group_prefix or delete the group"
                )
            );
        }
    }

    const ID: &str = "0190a0b0-c0d0-7e0f-8a1b-2c3d4e5f6a7b";

    fn log_id() -> LogId {
        ID.parse().expect("a valid id")
    }

    #[test]
    fn parses_v3_with_identity() {
        assert_eq!(
            parse_committed("g", KafkaOffset::Offset(9), &format!("walle:3:2:77:{ID}")),
            Ok(Some(SinkCommit {
                next: Offset(9),
                seq: 2,
                epoch: 77,
                log: Some(log_id()),
            }))
        );
    }

    #[test]
    fn parses_v2_and_v1_without_identity() {
        for (metadata, epoch) in [("walle:2:2:77", 77), ("walle:1:2", 0)] {
            let c = parse_committed("g", KafkaOffset::Offset(9), metadata)
                .unwrap()
                .unwrap();
            assert_eq!((c.seq, c.epoch, c.log), (2, epoch, None), "{metadata}");
        }
    }

    #[test]
    fn v3_with_bad_identity_is_fatal() {
        let short = &ID[..35];
        let simple = ID.replace('-', "");
        assert_eq!(simple.len(), 32);
        for id in ["", "xyz", short, simple.as_str()] {
            let err = parse_committed("g", KafkaOffset::Offset(5), &format!("walle:3:1:2:{id}"))
                .unwrap_err();
            assert_eq!(err.class, ErrorClass::Fatal, "id {id:?}");
            assert!(
                err.message.contains("holds offsets walle did not write"),
                "id {id:?}: {}",
                err.message
            );
        }
    }

    #[test]
    fn v3_with_extra_field_is_fatal() {
        let err = parse_committed("g", KafkaOffset::Offset(5), &format!("walle:3:1:2:{ID}:x"))
            .unwrap_err();
        assert_eq!(err.class, ErrorClass::Fatal);
        assert!(err.message.contains("holds offsets walle did not write"));
    }

    #[test]
    fn metadata_for_commit_writes_v3_or_v2() {
        let mut c = SinkCommit {
            next: Offset(9),
            seq: 2,
            epoch: 77,
            log: Some(log_id()),
        };
        assert_eq!(metadata_for_commit(&c), format!("walle:3:2:77:{ID}"));
        c.log = None;
        assert_eq!(metadata_for_commit(&c), "walle:2:2:77");
    }

    #[test]
    fn fenced_codes_are_fenced() {
        use RDKafkaErrorCode as C;
        for code in [C::Fenced, C::ProducerFenced, C::InvalidProducerEpoch] {
            assert_eq!(txn_error(&KafkaError::Global(code)), TxnError::Fenced);
        }
        assert_eq!(
            txn_error(&KafkaError::Global(C::TransactionalIdAuthorizationFailed)),
            TxnError::Unauthorized,
            "an ACL error is not fencing"
        );
        assert_eq!(
            txn_error(&KafkaError::Flush(C::OperationTimedOut)),
            TxnError::Other
        );
    }

    #[test]
    fn transactional_id_authorization_failure_at_open_is_fatal() {
        let e = KafkaError::Global(RDKafkaErrorCode::TransactionalIdAuthorizationFailed);
        let err = init_error("walle-p-0", &e);
        assert_eq!(err.class, ErrorClass::Fatal);
        assert!(
            err.message.starts_with(
                "kafka init_transactions: not authorized to use transactional.id \"walle-p-0\"; \
                 grant the client's principal WRITE and DESCRIBE on that transactional id in the \
                 cluster's ACLs: "
            ),
            "{}",
            err.message
        );
        assert!(!err.message.contains("fenced"), "{}", err.message);
        // Anything else that is not a transaction error stays retryable.
        let err = init_error(
            "walle-p-0",
            &KafkaError::Global(RDKafkaErrorCode::BrokerNotAvailable),
        );
        assert_eq!(err.class, ErrorClass::Retryable);
    }

    #[test]
    fn transactional_id_authorization_failure_during_write_is_unknown() {
        let e = KafkaError::Global(RDKafkaErrorCode::TransactionalIdAuthorizationFailed);
        match unauthorized("walle-p-0", COMMIT, &e) {
            TxnOutcome::Unknown(err) => {
                assert!(
                    err.message.starts_with(
                        "kafka commit_transaction: not authorized to use transactional.id \
                         \"walle-p-0\" (check the client's ACLs on that transactional id): "
                    ),
                    "{}",
                    err.message
                );
                assert!(err.message.ends_with("; transaction outcome unknown"));
                assert!(!err.message.contains("fenced"), "{}", err.message);
            }
            other => panic!("expected Unknown, got {other:?}"),
        }
    }

    #[test]
    fn unstable_offsets_are_retryable() {
        let e = fetch_error(
            "g",
            &KafkaError::MetadataFetch(RDKafkaErrorCode::UnstableOffsetCommit),
        );
        assert_eq!(e.class, ErrorClass::Retryable);
        let e = fetch_error(
            "g",
            &KafkaError::MetadataFetch(RDKafkaErrorCode::GroupAuthorizationFailed),
        );
        assert_eq!(e.class, ErrorClass::Fatal);
    }

    fn config(extra: serde_json::Value) -> KafkaConfig {
        let mut c = serde_json::json!({"brokers": "127.0.0.1:1", "topic": "cdc"});
        for (k, v) in extra.as_object().cloned().unwrap_or_default() {
            c[k] = v;
        }
        KafkaConfig::from_value(c).unwrap()
    }

    #[test]
    fn new_needs_no_broker_and_validates() {
        let sink = KafkaTransactionalSink::new("p", config(serde_json::json!({}))).unwrap();
        assert_eq!(sink.kind(), "kafka");
        assert_eq!(sink.client_props["bootstrap.servers"], "127.0.0.1:1");
        for k in PRODUCER_ONLY {
            assert!(!sink.client_props.contains_key(*k), "{k}");
        }
        let err = KafkaTransactionalSink::new("p", config(serde_json::json!({"acks": "leader"})))
            .err()
            .unwrap();
        assert_eq!(err.class, ErrorClass::Fatal);
        let err = KafkaTransactionalSink::new("p", config(serde_json::json!({"topic": "a{b}"})))
            .err()
            .unwrap();
        assert_eq!(err.class, ErrorClass::Fatal);
    }

    #[test]
    fn abandoned_call_does_not_block_runtime_shutdown() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let abandoned = rt.block_on(blocking_within(Duration::from_millis(50), move || {
            // Blocks far past the watchdog, until released below.
            let _ = held.recv_timeout(Duration::from_secs(60));
        }));
        assert!(abandoned.is_none(), "the watchdog gave up on the call");
        let started = Instant::now();
        drop(rt);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "runtime drop took {:?}",
            started.elapsed()
        );
        drop(release);
    }

    #[tokio::test]
    async fn watchdogged_call_returns_its_value_and_panic() {
        assert_eq!(blocking_within(Duration::from_secs(5), || 7).await, Some(7));
        let panicked = tokio::spawn(blocking_within(Duration::from_secs(5), || -> u8 {
            panic!("boom")
        }))
        .await
        .unwrap_err();
        assert!(panicked.is_panic());
    }

    #[tokio::test]
    async fn open_without_a_broker_is_retryable() {
        let sink = KafkaTransactionalSink::new(
            "p",
            config(serde_json::json!({
                "message_timeout_ms": 1000,
                "transactions": {"timeout_ms": 1000},
            })),
        )
        .unwrap();
        let started = Instant::now();
        let err = sink.open(0).await.err().expect("no broker");
        assert_eq!(err.class, ErrorClass::Retryable, "{}", err.message);
        assert!(started.elapsed() < Duration::from_secs(10));
    }
}
