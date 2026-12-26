//! Sinks: where processed changes are delivered.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::Change;
use crate::log::{LogId, Offset};

#[path = "waves.rs"]
pub mod waves;

/// Whether retrying the same message can succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    Retryable,
    Fatal,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct SinkError {
    pub class: ErrorClass,
    pub message: String,
    /// The sink's protocol status, when it has one (the webhook's HTTP status). Stored with a
    /// parked entry so its kind can be shown without the message.
    pub status: Option<u16>,
}

impl SinkError {
    pub fn retryable(message: impl Into<String>) -> Self {
        Self {
            class: ErrorClass::Retryable,
            message: message.into(),
            status: None,
        }
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        Self {
            class: ErrorClass::Fatal,
            message: message.into(),
            status: None,
        }
    }

    /// This error with the sink's protocol `status`.
    pub fn with_status(mut self, status: u16) -> Self {
        self.status = Some(status);
        self
    }
}

/// One entry per input message, same order, same length.
///
/// Ordering contract: once a message gets any error (`Retryable` or `Fatal`), later messages of
/// the batch that share its group key must not be delivered by the sink either (report them
/// `Retryable`), so a retry keeps per-key order. Sinks that cannot tell groups apart stop at the
/// first failure. The worker additionally treats every message after the first failure in a group
/// as undelivered.
pub type BatchOutcome = Vec<Result<(), SinkError>>;

/// Reported for a change not delivered because an earlier change of its key in the same batch
/// failed (the ordering contract of [`BatchOutcome`]).
pub const EARLIER_KEY_FAILED: &str = "not delivered: an earlier change of its key failed";

/// Whether the worker still owns the partition it is delivering for. A sink checks it as late as
/// it can before an effect leaves the process (a request body chunk, a produce, a publish), so a
/// worker that lost its partition mid-call stops writing. It never becomes valid again once
/// invalid.
pub trait DeliveryFence: Send + Sync {
    fn is_valid(&self) -> bool;
}

/// The fence of a delivery that cannot lose its partition: `cluster.mode: single` (one process
/// owns every partition) and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AlwaysValid;

impl DeliveryFence for AlwaysValid {
    fn is_valid(&self) -> bool {
        true
    }
}

/// Leased mode: the partition's lease guard, valid while the lease is held.
impl DeliveryFence for crate::cluster::LeaseGuard {
    fn is_valid(&self) -> bool {
        crate::cluster::LeaseGuard::is_valid(self)
    }
}

/// What the worker knows about one sink call: the pipeline and partition the batch comes from,
/// the epoch of the delivering owner, each change's log offset, and the fence of the owner's
/// lease.
///
/// `epoch` is the partition's lease epoch in leased mode (strictly increasing per partition of a
/// pipeline across owners: partition leases are per pipeline, so two pipelines' partition 3 have
/// unrelated epochs) and the process's consumer lease epoch in single mode. `offsets` has exactly
/// one entry per change of the batch, in the same order: the change's offset in the partition's
/// stream (unique per partition and increasing in log order; a pipeline reads only its source's
/// namespace, whose stream begins with the shared range of every source written before
/// migration 0017). A receiver can reject a delivery whose epoch is
/// below the highest it has seen for the (pipeline, partition), or apply a change only when its
/// offset is above the last one applied for its (pipeline, source, namespace, table, key).
///
/// One input change can fan out to several output changes that share an offset. They differ in
/// `output_index` (the payload's `output_index` and the `walle-output-index` header, present only
/// above 0), so a fenced receiver orders by `(offset, output_index)` lexicographically, where an
/// absent `output_index` is 0.
#[derive(Clone, Copy)]
pub struct Delivery<'a> {
    /// The id of the pipeline delivering.
    pub pipeline: &'a str,
    pub partition: u32,
    pub epoch: u64,
    pub offsets: &'a [u64],
    pub fence: &'a dyn DeliveryFence,
}

impl std::fmt::Debug for Delivery<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Delivery")
            .field("pipeline", &self.pipeline)
            .field("partition", &self.partition)
            .field("epoch", &self.epoch)
            .field("offsets", &self.offsets)
            .field("valid", &self.fence.is_valid())
            .finish()
    }
}

impl<'a> Delivery<'a> {
    /// What this delivery adds to `change`, the one at `index` of its batch. A missing offset
    /// (an `offsets` shorter than the batch, a caller bug) is `None` rather than a panic. The
    /// replay mark is the change's own, so a replayed change can never be sent as a live one.
    pub fn fencing<'c>(&self, index: usize, change: &'c Change) -> Fencing<'c>
    where
        'a: 'c,
    {
        Fencing {
            pipeline: self.pipeline,
            partition: self.partition,
            epoch: self.epoch,
            offset: self.offsets.get(index).copied(),
            replay: change.replay.as_deref(),
        }
    }
}

/// What a fenced delivery adds to one change on the wire: the `walle-pipeline`,
/// `walle-partition` and `walle-epoch` headers ([`Self::headers`]; a replayed change has
/// `walle-replay-id` in place of `walle-epoch`) and the change's log `offset` in the payload
/// (`None`: omitted).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fencing<'a> {
    pub pipeline: &'a str,
    pub partition: u32,
    pub epoch: u64,
    pub offset: Option<u64>,
    /// Set for a replay's delivery: `epoch` is then the replay's lease epoch, which must not
    /// reach a receiver as `walle-epoch` (it is not comparable with the live epochs).
    pub replay: Option<&'a crate::replay::ReplayMark>,
}

impl Fencing<'_> {
    /// The fencing headers as `(name, value)`, in the order the sinks send them. The third is
    /// `walle-epoch` for a live delivery and `walle-replay-id` for a replay's, which carries no
    /// `walle-epoch`.
    pub fn headers(&self) -> [(&'static str, String); 3] {
        use crate::payload::{HEADER_EPOCH, HEADER_PARTITION, HEADER_PIPELINE, HEADER_REPLAY_ID};
        let third = match self.replay {
            Some(mark) => (HEADER_REPLAY_ID, mark.id.to_string()),
            None => (HEADER_EPOCH, self.epoch.to_string()),
        };
        [
            (HEADER_PIPELINE, self.pipeline.to_owned()),
            (HEADER_PARTITION, self.partition.to_string()),
            third,
        ]
    }
}

/// The headers that say which delivery `change` belongs to: [`Fencing::headers`] for a fenced
/// delivery; without one, `walle-replay-id` alone for a replayed change and nothing for a live
/// one. The mark is the change's own, whatever `fencing.replay` says, so a replayed change never
/// carries `walle-epoch`. SQS and SNS send only these; every other sink with headers sends
/// [`delivery_headers`].
pub fn fencing_headers(
    change: &Change,
    fencing: Option<Fencing<'_>>,
) -> Vec<(&'static str, String)> {
    match fencing {
        Some(f) => Fencing {
            replay: change.replay.as_deref().or(f.replay),
            ..f
        }
        .headers()
        .into(),
        None => change
            .replay
            .iter()
            .map(|mark| (crate::payload::HEADER_REPLAY_ID, mark.id.to_string()))
            .collect(),
    }
}

/// [`fencing_headers`], then the replay's [`replay_headers`](crate::payload::replay_headers)
/// (none for a live change), in the order the sinks send them.
pub fn delivery_headers(
    change: &Change,
    fencing: Option<Fencing<'_>>,
) -> Vec<(&'static str, String)> {
    let mut headers = fencing_headers(change, fencing);
    headers.extend(crate::payload::replay_headers(change));
    headers
}

#[async_trait]
pub trait Sink: Send + Sync {
    fn kind(&self) -> &'static str;

    /// Deliver `batch`; the outcome has exactly one entry per message, in order.
    async fn deliver(&self, batch: &[Change]) -> BatchOutcome;

    /// [`Self::deliver`] with the delivery's context ([`Delivery`]): the worker always calls this
    /// one. A sink that can stop writing once `delivery.fence` is invalid, or that passes the
    /// partition, epoch and offsets on to its receiver, overrides it. Default: `deliver(batch)`.
    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        let _ = delivery;
        self.deliver(batch).await
    }

    async fn flush(&self) -> Result<(), SinkError> {
        Ok(())
    }
}

/// What a transactional sink has durably recorded for one partition: the next walle log offset
/// (*K*), the transaction sequence (*S*), which grows by one per committed transaction, and the
/// lease epoch of the worker that wrote it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkCommit {
    pub next: Offset,
    pub seq: u64,
    /// The writer's `ConsumerLease` epoch. `0` means unknown (a commit written before the sink
    /// recorded epochs). It identifies which worker's transaction took `seq`; it is not part of
    /// the position (*K*/*S*), so reconciling compares only `next` and `seq`.
    pub epoch: u64,
    /// The walle log the position belongs to (decision L5). `None`: written before sinks
    /// recorded it. Like `epoch` it is not part of the position, so [`same_position`] ignores
    /// it.
    ///
    /// [`same_position`]: SinkCommit::same_position
    pub log: Option<LogId>,
}

impl SinkCommit {
    /// The same position (*K* and *S*), whichever worker wrote it.
    pub fn same_position(&self, other: &Self) -> bool {
        self.next == other.next && self.seq == other.seq
    }
}

/// How one `SinkSession::write` ended, and what is visible at the sink in each case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnOutcome {
    /// Every change of the batch is visible and `commit` is recorded.
    Committed,
    /// Nothing is visible. The same batch may be written again.
    Retry(SinkError),
    /// Nothing is visible. The changes at these batch indexes (ascending, non-empty) fail
    /// permanently; the caller drops them and writes the rest again.
    Rejected(Vec<(usize, SinkError)>),
    /// A newer session owns the partition. Nothing more from this session is visible or will be;
    /// the caller must stop.
    Fenced(String),
    /// Whether the transaction committed is unknown. The caller must reopen the partition and
    /// compare the reported `seq` to decide.
    Unknown(SinkError),
}

/// A sink that commits a batch and the partition's position atomically (exactly_once delivery).
#[async_trait]
pub trait TransactionalSink: Send + Sync {
    fn kind(&self) -> &'static str;

    /// Fence earlier sessions of `partition`, then report what is committed (`None` = nothing).
    /// `Retryable` errors may be retried; `Fatal` ones need an operator.
    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError>;
}

/// An open, fencing session of one partition.
#[async_trait]
pub trait SinkSession: Send {
    /// All of `batch` plus `commit`, atomically. `batch` may be empty (offset-only transaction).
    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome;

    /// [`Self::write`] with the delivery's context ([`Delivery`]): the worker always calls this
    /// one. `delivery.epoch` equals `commit.epoch`. Default: `write(batch, commit)`.
    async fn write_fenced(
        &mut self,
        batch: &[Change],
        delivery: Delivery<'_>,
        commit: SinkCommit,
    ) -> TxnOutcome {
        let _ = delivery;
        self.write(batch, commit).await
    }
}

/// What a pipeline promises about delivery to its sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryGuarantee {
    AtMostOnce,
    AtLeastOnce,
    ExactlyOnce,
}

impl DeliveryGuarantee {
    /// The config spelling (snake_case).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AtMostOnce => "at_most_once",
            Self::AtLeastOnce => "at_least_once",
            Self::ExactlyOnce => "exactly_once",
        }
    }
}

impl std::fmt::Display for DeliveryGuarantee {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a sink kind can do, declared by its factory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkCapabilities {
    /// Delivery guarantees the sink can honour.
    pub guarantees: &'static [DeliveryGuarantee],
    /// Whether `deliver` reports an independent outcome for each message of a batch. When
    /// `false`, every outcome of a batch has the same `Ok`/`Err` class.
    pub per_message_outcome: bool,
}

/// What `walle check --connect` tells a sink kind about one pipeline.
#[derive(Debug, Clone)]
pub struct SinkCheck<'a> {
    pub pipeline: &'a str,
    pub delivery: DeliveryGuarantee,
    /// The pipeline's `sink.config`.
    pub config: serde_json::Value,
    /// The route fields the pipeline sets (the keys of `route`).
    pub routed_fields: &'a [&'a str],
    /// `on_failure.retry.max`: the longest backoff before a failed change is delivered again.
    pub retry_max: std::time::Duration,
}

/// Builds a sink of one kind from its JSON config. Invalid config → `Fatal`.
pub trait SinkFactory: Send + Sync {
    fn kind(&self) -> &'static str;
    fn capabilities(&self) -> SinkCapabilities;
    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError>;

    /// Route fields this kind can consume; a pipeline's `route` may set only these.
    fn route_fields(&self) -> &'static [crate::RouteField] {
        &[]
    }

    /// Those of [`route_fields`](Self::route_fields) that take the place of the address in
    /// `sink.config` (a topic, a queue), so that a routed change does not go where the config says.
    /// Not one that only adds to that address, nor one that changes the record and not where it
    /// goes.
    fn address_fields(&self) -> &'static [&'static str] {
        &[]
    }

    /// The JSON Schema of this kind's `sink.config`, for the generated config schema and
    /// reference (D4); `generator` collects the definitions it refers to. Default: any value.
    fn config_schema(&self, _generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::Schema::from(true)
    }

    /// Builds the exactly_once form of the sink for `pipeline`; `None` if the kind has none.
    fn build_transactional(
        &self,
        _pipeline: &str,
        _config: serde_json::Value,
    ) -> Option<Result<Arc<dyn TransactionalSink>, SinkError>> {
        None
    }

    /// A read-only look at the system the sink delivers to, for `walle check --connect`. The
    /// future owns what it needs (it may outlive `target`); its findings use the subject
    /// `pipeline <id>`. Never creates or changes anything. `None`: the kind has no such check.
    fn check(
        &self,
        _target: SinkCheck<'_>,
    ) -> Option<futures::future::BoxFuture<'static, Vec<crate::preflight::Finding>>> {
        None
    }
}

/// All sink kinds known to this binary.
#[derive(Default)]
pub struct SinkRegistry {
    factories: HashMap<&'static str, Box<dyn SinkFactory>>,
}

impl SinkRegistry {
    /// # Panics
    /// If a factory of the same kind is already registered.
    pub fn register(&mut self, factory: Box<dyn SinkFactory>) {
        let kind = factory.kind();
        assert!(
            self.factories.insert(kind, factory).is_none(),
            "duplicate sink kind: {kind}"
        );
    }

    pub fn build(&self, kind: &str, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        self.factories
            .get(kind)
            .ok_or_else(|| SinkError::fatal(format!("unknown sink kind: {kind}")))?
            .build(config)
    }

    pub fn build_transactional(
        &self,
        kind: &str,
        pipeline: &str,
        config: serde_json::Value,
    ) -> Result<Arc<dyn TransactionalSink>, SinkError> {
        self.factories
            .get(kind)
            .ok_or_else(|| SinkError::fatal(format!("unknown sink kind: {kind}")))?
            .build_transactional(pipeline, config)
            .unwrap_or_else(|| {
                Err(SinkError::fatal(format!(
                    "sink {kind} does not support exactly_once"
                )))
            })
    }

    /// Capabilities of a registered kind; `None` if the kind is unknown.
    pub fn capabilities(&self, kind: &str) -> Option<SinkCapabilities> {
        self.factories.get(kind).map(|f| f.capabilities())
    }

    /// Route fields of a registered kind; `None` if the kind is unknown.
    pub fn route_fields(&self, kind: &str) -> Option<&'static [crate::RouteField]> {
        self.factories.get(kind).map(|f| f.route_fields())
    }

    /// The route fields of a registered kind that replace its configured address
    /// ([`SinkFactory::address_fields`]); none if the kind is unknown.
    pub fn address_fields(&self, kind: &str) -> &'static [&'static str] {
        self.factories.get(kind).map_or(&[], |f| f.address_fields())
    }

    /// The `sink.config` schema of a registered kind; `None` if the kind is unknown.
    pub fn config_schema(
        &self,
        kind: &str,
        generator: &mut schemars::SchemaGenerator,
    ) -> Option<schemars::Schema> {
        self.factories.get(kind).map(|f| f.config_schema(generator))
    }

    /// The connected check of `kind` for one pipeline; `None` if the kind is unknown or has none.
    pub fn check(
        &self,
        kind: &str,
        target: SinkCheck<'_>,
    ) -> Option<futures::future::BoxFuture<'static, Vec<crate::preflight::Finding>>> {
        self.factories.get(kind)?.check(target)
    }

    /// Registered kinds, sorted.
    pub fn kinds(&self) -> Vec<&'static str> {
        let mut kinds: Vec<_> = self.factories.keys().copied().collect();
        kinds.sort_unstable();
        kinds
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Change;
    use async_trait::async_trait;

    struct Null;

    #[async_trait]
    impl Sink for Null {
        fn kind(&self) -> &'static str {
            "null"
        }
        async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
            batch.iter().map(|_| Ok(())).collect()
        }
    }

    struct NullFactory(&'static str);

    impl SinkFactory for NullFactory {
        fn kind(&self) -> &'static str {
            self.0
        }
        fn capabilities(&self) -> SinkCapabilities {
            SinkCapabilities {
                guarantees: &[DeliveryGuarantee::AtLeastOnce],
                per_message_outcome: true,
            }
        }
        fn build(&self, _config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
            Ok(Box::new(Null))
        }
    }

    #[test]
    fn registry_builds_registered_kind() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        let sink = r.build("null", serde_json::Value::Null).unwrap();
        assert_eq!(sink.kind(), "null");
    }

    #[test]
    fn registry_unknown_kind_is_fatal() {
        let r = SinkRegistry::default();
        let err = r
            .build("nope", serde_json::Value::Null)
            .err()
            .expect("error");
        assert_eq!(err.class, ErrorClass::Fatal);
        assert_eq!(err.to_string(), "unknown sink kind: nope");
    }

    #[test]
    #[should_panic(expected = "duplicate sink kind: null")]
    fn registry_duplicate_kind_panics() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        r.register(Box::new(NullFactory("null")));
    }

    #[test]
    fn registry_route_fields_default_empty() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        assert_eq!(r.route_fields("null"), Some(&[][..]));
        assert_eq!(r.route_fields("nope"), None);
    }

    #[test]
    fn registry_config_schema_defaults_to_any_value() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        let mut generator = schemars::SchemaGenerator::default();
        assert_eq!(
            r.config_schema("null", &mut generator),
            Some(schemars::Schema::from(true))
        );
        assert!(r.config_schema("nope", &mut generator).is_none());
    }

    #[test]
    fn registry_check_defaults_to_none() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        let target = || SinkCheck {
            pipeline: "p",
            delivery: DeliveryGuarantee::AtLeastOnce,
            config: serde_json::Value::Null,
            routed_fields: &[],
            retry_max: std::time::Duration::from_secs(1),
        };
        assert!(r.check("null", target()).is_none());
        assert!(r.check("nope", target()).is_none());
    }

    #[test]
    fn kinds_sorted() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("webhook")));
        r.register(Box::new(NullFactory("kafka")));
        assert_eq!(r.kinds(), vec!["kafka", "webhook"]);
    }

    #[test]
    fn capabilities_lookup() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        let caps = r.capabilities("null").expect("registered");
        assert_eq!(caps.guarantees, &[DeliveryGuarantee::AtLeastOnce]);
        assert!(caps.per_message_outcome);
        assert_eq!(r.capabilities("nope"), None);
    }

    #[test]
    fn delivery_guarantee_snake_case() {
        for (g, s) in [
            (DeliveryGuarantee::AtMostOnce, "at_most_once"),
            (DeliveryGuarantee::AtLeastOnce, "at_least_once"),
            (DeliveryGuarantee::ExactlyOnce, "exactly_once"),
        ] {
            assert_eq!(g.to_string(), s);
            assert_eq!(serde_json::to_value(g).unwrap(), serde_json::json!(s));
        }
    }

    #[tokio::test]
    async fn default_flush_is_ok() {
        assert!(Null.flush().await.is_ok());
    }

    struct NullSession {
        writes: std::sync::Arc<std::sync::Mutex<Vec<(usize, SinkCommit)>>>,
    }

    #[async_trait]
    impl SinkSession for NullSession {
        async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome {
            self.writes.lock().unwrap().push((batch.len(), commit));
            TxnOutcome::Committed
        }
    }

    struct NullTxnSink;

    #[async_trait]
    impl TransactionalSink for NullTxnSink {
        fn kind(&self) -> &'static str {
            "nulltxn"
        }
        async fn open(
            &self,
            _partition: u32,
        ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
            Ok((
                Box::new(NullSession {
                    writes: Default::default(),
                }),
                None,
            ))
        }
    }

    struct NullTxn;

    impl SinkFactory for NullTxn {
        fn kind(&self) -> &'static str {
            "nulltxn"
        }
        fn capabilities(&self) -> SinkCapabilities {
            SinkCapabilities {
                guarantees: &[DeliveryGuarantee::ExactlyOnce],
                per_message_outcome: true,
            }
        }
        fn build(&self, _config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
            Ok(Box::new(Null))
        }
        fn build_transactional(
            &self,
            _pipeline: &str,
            _config: serde_json::Value,
        ) -> Option<Result<Arc<dyn TransactionalSink>, SinkError>> {
            Some(Ok(Arc::new(NullTxnSink)))
        }
    }

    #[tokio::test]
    async fn registry_builds_transactional_kind() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullTxn));
        let sink = r
            .build_transactional("nulltxn", "p1", serde_json::Value::Null)
            .unwrap();
        assert_eq!(sink.kind(), "nulltxn");
        let (mut session, committed) = sink.open(0).await.unwrap();
        assert_eq!(committed, None);
        let commit = SinkCommit {
            next: Offset(1),
            seq: 1,
            epoch: 1,
            log: None,
        };
        assert_eq!(session.write(&[], commit).await, TxnOutcome::Committed);
    }

    #[test]
    fn registry_transactional_unknown_kind_is_fatal() {
        let r = SinkRegistry::default();
        let err = r
            .build_transactional("nope", "p1", serde_json::Value::Null)
            .err()
            .expect("error");
        assert_eq!(err.class, ErrorClass::Fatal);
        assert_eq!(err.to_string(), "unknown sink kind: nope");
    }

    #[test]
    fn registry_transactional_unsupported_is_fatal() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        let err = r
            .build_transactional("null", "p1", serde_json::Value::Null)
            .err()
            .expect("error");
        assert_eq!(err.class, ErrorClass::Fatal);
        assert_eq!(err.to_string(), "sink null does not support exactly_once");
    }

    /// Records what reached `deliver` (the batch length) so the default `deliver_fenced` can be
    /// told apart from an override.
    #[derive(Default)]
    struct PlainOnly {
        delivered: std::sync::Mutex<Vec<usize>>,
    }

    #[async_trait]
    impl Sink for PlainOnly {
        fn kind(&self) -> &'static str {
            "plain"
        }
        async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
            self.delivered.lock().unwrap().push(batch.len());
            batch
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    if i == 1 {
                        Err(SinkError::retryable("second"))
                    } else {
                        Ok(())
                    }
                })
                .collect()
        }
    }

    fn two() -> Vec<Change> {
        vec![sample_change(1), sample_change(2)]
    }

    fn sample_change(lsn: u64) -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: crate::SourceId::from("s"),
            namespace: "public".into(),
            table: "t".into(),
            op: crate::Op::Insert,
            key: crate::Row(vec![crate::Value::Int(1)]),
            before: None,
            after: None,
            changed_cols: None,
            schema_version: 1,
            position: crate::Position::postgres(lsn, 0),
            txn: None,
            origin: crate::Origin::Stream,
            route: None,
            message: None,
            schema: None,
            trace: None,
        }
    }

    #[tokio::test]
    async fn default_deliver_fenced_delegates_to_deliver() {
        let sink = PlainOnly::default();
        let batch = two();
        let plain = sink.deliver(&batch).await;
        let delivery = Delivery {
            pipeline: "p",
            partition: 3,
            epoch: 7,
            offsets: &[10, 11],
            fence: &AlwaysValid,
        };
        let fenced = sink.deliver_fenced(&batch, delivery).await;
        assert_eq!(fenced, plain);
        assert_eq!(*sink.delivered.lock().unwrap(), vec![2, 2]);
    }

    #[tokio::test]
    async fn default_write_fenced_delegates_to_write() {
        let writes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut session = NullSession {
            writes: std::sync::Arc::clone(&writes),
        };
        let commit = SinkCommit {
            next: Offset(12),
            seq: 4,
            epoch: 7,
            log: None,
        };
        let delivery = Delivery {
            pipeline: "p",
            partition: 3,
            epoch: 7,
            offsets: &[10, 11],
            fence: &AlwaysValid,
        };
        let outcome = session.write_fenced(&two(), delivery, commit).await;
        assert_eq!(outcome, TxnOutcome::Committed);
        assert_eq!(*writes.lock().unwrap(), vec![(2, commit)]);
    }

    #[test]
    fn always_valid_fence_is_valid() {
        assert!(AlwaysValid.is_valid());
        let fence: &dyn DeliveryFence = &AlwaysValid;
        assert!(fence.is_valid());
    }

    #[tokio::test]
    async fn lease_guard_is_a_delivery_fence() {
        use crate::cluster::{GuardClock, LeaseGuard, LeaseName, ManualClock};
        let clock = std::sync::Arc::new(ManualClock::new());
        let deadline = clock.now() + std::time::Duration::from_secs(5);
        let name = LeaseName::Partition {
            pipeline: "p".into(),
            partition: 0,
        };
        let (_control, guard) = LeaseGuard::issue(name, 9, deadline, clock.clone());
        let fence: &dyn DeliveryFence = &guard;
        assert!(fence.is_valid());
        clock.advance(std::time::Duration::from_secs(5));
        assert!(!fence.is_valid());
    }

    #[test]
    fn delivery_is_copy_and_debug_shows_context() {
        let delivery = Delivery {
            pipeline: "p",
            partition: 2,
            epoch: 5,
            offsets: &[1, 2, 3],
            fence: &AlwaysValid,
        };
        let copy = delivery;
        assert_eq!(
            (copy.partition, copy.epoch, copy.offsets),
            (2, 5, &[1, 2, 3][..])
        );
        let debug = format!("{delivery:?}");
        assert!(
            debug.contains("pipeline: \"p\"")
                && debug.contains("partition: 2")
                && debug.contains("epoch: 5"),
            "{debug}"
        );
        assert!(debug.contains("valid: true"), "{debug}");
    }

    #[test]
    fn replay_fencing_headers_omit_walle_epoch() {
        let mark = crate::replay::ReplayMark {
            id: crate::replay::ReplayId("rp-7".into()),
            epoch: 5,
        };
        let f = Fencing {
            pipeline: "hooks",
            partition: 3,
            epoch: 5,
            offset: Some(1),
            replay: Some(&mark),
        };
        let headers = f.headers();
        assert_eq!(
            headers,
            [
                ("walle-pipeline", "hooks".to_owned()),
                ("walle-partition", "3".to_owned()),
                ("walle-replay-id", "rp-7".to_owned()),
            ]
        );
        assert!(headers.iter().all(|(name, _)| *name != "walle-epoch"));
    }

    #[test]
    fn fencing_of_a_change_and_its_headers() {
        let delivery = Delivery {
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offsets: &[40, 41],
            fence: &AlwaysValid,
        };
        let live = fenced_change();
        let f = delivery.fencing(1, &live);
        assert_eq!(
            f,
            Fencing {
                pipeline: "hooks",
                partition: 3,
                epoch: 9,
                offset: Some(41),
                replay: None,
            }
        );
        assert_eq!(
            delivery.fencing(2, &live).offset,
            None,
            "a missing offset is omitted"
        );
        assert_eq!(
            f.headers(),
            [
                ("walle-pipeline", "hooks".to_owned()),
                ("walle-partition", "3".to_owned()),
                ("walle-epoch", "9".to_owned()),
            ]
        );
    }

    fn fenced_change() -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: crate::SourceId::from("main"),
            namespace: "public".into(),
            table: "users".into(),
            op: crate::Op::Delete,
            key: crate::Row(vec![crate::Value::Int(1)]),
            before: None,
            after: None,
            changed_cols: None,
            position: crate::Position::postgres(1, 0),
            txn: None,
            schema_version: 1,
            origin: crate::Origin::Stream,
            message: None,
            route: None,
            schema: None,
            trace: None,
        }
    }

    #[test]
    fn fencing_takes_the_replay_mark_from_the_change() {
        let mut c = fenced_change();
        c.replay = Some(Arc::new(crate::replay::ReplayMark {
            id: crate::replay::ReplayId("rp-7".into()),
            epoch: 5,
        }));
        let delivery = Delivery {
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offsets: &[40],
            fence: &AlwaysValid,
        };
        let f = delivery.fencing(0, &c);
        assert_eq!(f.replay, c.replay.as_deref());
        let names = |headers: Vec<(&'static str, String)>| {
            headers.into_iter().map(|(n, _)| n).collect::<Vec<_>>()
        };
        assert_eq!(
            names(delivery_headers(&c, Some(f))),
            [
                "walle-pipeline",
                "walle-partition",
                "walle-replay-id",
                "walle-replay-epoch",
                "walle-replay-of",
            ]
        );
        assert_eq!(
            names(delivery_headers(&c, None)),
            ["walle-replay-id", "walle-replay-epoch", "walle-replay-of"]
        );
        // A `Fencing` built by hand without the mark cannot make a replayed change a live one.
        let unmarked = Fencing { replay: None, ..f };
        assert_eq!(
            delivery_headers(&c, Some(unmarked)),
            delivery_headers(&c, Some(f))
        );
        assert_eq!(fencing_headers(&c, Some(unmarked)), f.headers());
        let live = fenced_change();
        assert_eq!(delivery_headers(&live, None), []);
        assert_eq!(
            delivery_headers(&live, Some(delivery.fencing(0, &live))),
            delivery.fencing(0, &live).headers()
        );
    }

    #[test]
    fn sink_commit_is_copy_and_ordered_fields() {
        let a = SinkCommit {
            next: Offset(5),
            seq: 2,
            epoch: 7,
            log: None,
        };
        let b = a;
        assert_eq!(a, b);
        assert_eq!((a.next, a.seq, a.epoch), (Offset(5), 2, 7));
        let other_seq = SinkCommit { seq: 3, ..a };
        assert_ne!(a, other_seq);
        assert!(!a.same_position(&other_seq));
        let other_writer = SinkCommit { epoch: 8, ..a };
        assert_ne!(a, other_writer);
        assert!(a.same_position(&other_writer));
    }
}
