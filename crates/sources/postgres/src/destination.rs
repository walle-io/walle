//! The etl destination that appends replication events to walle's log.

use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use etl::{
    data::TableRow,
    destination::{
        Destination, DestinationWriteStatus, DropTableForCopyResult, TableCopyBatchId,
        WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
    },
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    event::Event,
    schema::{ReplicatedTableSchema, SnapshotId, TableId},
};
use futures::{
    FutureExt as _, StreamExt as _,
    future::{BoxFuture, Shared},
    stream::FuturesUnordered,
};
use opentelemetry::{KeyValue, metrics::MeterProvider as _};
use tokio::task::JoinSet;
use walle_core::{
    Change, SourceId, Txn,
    emit::Emitter,
    log::LogError,
    schema::{Column, NewSchema, SchemaError, SchemaRegistry},
};

use tracing::Instrument as _;
use walle_telemetry::{ClusterMetrics, SourceMetrics, trace::current_traceparent};

use crate::backfill::reconcile::{Reconciler, StreamBatch};
use crate::convert::{
    ChangeContext, convert_event, group_key_with, schema_columns, txn_from_begin,
};
use crate::union::TEXT_FALLBACK_FACT;

/// The schema the stream last decoded each table with, and its registered version: what a
/// backfill chunk of that table is read and stamped with. Shared across the pipelines of one
/// source run; written only when a table's column set changes (a sighting), so a steady stream
/// never takes its lock.
#[derive(Default)]
pub(crate) struct StreamSchemas {
    by_table: Mutex<HashMap<(String, String), (ReplicatedTableSchema, u32)>>,
}

impl StreamSchemas {
    pub fn get(&self, namespace: &str, table: &str) -> Option<(ReplicatedTableSchema, u32)> {
        self.by_table
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(namespace.to_owned(), table.to_owned()))
            .cloned()
    }

    fn set(&self, namespace: &str, table: &str, schema: &ReplicatedTableSchema, version: u32) {
        self.by_table
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                (namespace.to_owned(), table.to_owned()),
                (schema.clone(), version),
            );
    }
}

/// One converted write: its changes (each with the schema it was decoded with), the largest end
/// LSN of its `Commit`s, and the old group keys of its key-changing updates.
struct Converted<'a> {
    changes: Vec<(Change, &'a ReplicatedTableSchema)>,
    commit_end_lsn: Option<u64>,
    /// `(index into changes, old group key)`, ascending; empty unless an update changed its key.
    moved_keys: Vec<(usize, Bytes)>,
}

/// Identifies one registered column set: etl's snapshot of the table plus the masks that select
/// the replicated and identity columns out of it.
type SchemaCacheKey = (TableId, SnapshotId, Vec<u8>, Vec<u8>);

fn cache_key(schema: &ReplicatedTableSchema) -> SchemaCacheKey {
    (
        schema.id(),
        schema.inner().snapshot_id,
        schema.replication_mask().as_slice().to_vec(),
        schema.identity_mask().as_slice().to_vec(),
    )
}

/// Records the reader's [`SourceMetrics`]; the `source` attribute is built once.
#[derive(Clone)]
pub(crate) struct Recorder {
    metrics: SourceMetrics,
    /// Where cluster events go (`walsender_terminated`); a no-op meter until set.
    cluster: ClusterMetrics,
    source: [KeyValue; 1],
}

impl Recorder {
    pub(crate) fn new(metrics: SourceMetrics, source: &SourceId) -> Self {
        let meter = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
        Self {
            metrics,
            cluster: ClusterMetrics::new(&meter),
            source: [KeyValue::new("source", source.to_string())],
        }
    }

    pub(crate) fn cluster(&self) -> &ClusterMetrics {
        &self.cluster
    }

    /// Record cluster events into `cluster` instead of the default no-op meter.
    pub(crate) fn with_cluster(mut self, cluster: ClusterMetrics) -> Self {
        self.cluster = cluster;
        self
    }

    /// A recorder on a no-op meter, the default until metrics are configured.
    pub(crate) fn noop(source: &SourceId) -> Self {
        let meter = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
        Self::new(SourceMetrics::new(&meter), source)
    }

    pub(crate) fn restart_for_schema_change(&self) {
        self.metrics.restarts.add(
            1,
            &[
                self.source[0].clone(),
                KeyValue::new("reason", "schema_change"),
            ],
        );
    }

    /// A reader leader terminated the stale walsender holding its slot (`takeover_terminate`).
    pub(crate) fn walsender_terminated(&self) {
        self.cluster
            .walsender_terminated(&self.source[0].value.to_string());
    }

    fn registration(&self, table: &str) {
        self.metrics.schema_registrations.add(
            1,
            &[
                self.source[0].clone(),
                KeyValue::new("table", table.to_owned()),
            ],
        );
    }

    /// A batch reached `write_events`: each change's age since the source commit, and the batch's
    /// fill span. Recorded at receipt, so an etl retry of a failed batch records it again.
    fn received<'a>(&self, changes: impl IntoIterator<Item = &'a Change>) {
        let mut oldest = i64::MAX;
        let mut newest = i64::MIN;
        let now_micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
        for txn in changes.into_iter().filter_map(|c| c.txn.as_ref()) {
            // Clock skew between the source and this host can make the difference negative.
            let micros = now_micros.saturating_sub(txn.commit_ts).max(0);
            self.metrics
                .receive_latency
                .record(micros as f64 / 1_000_000.0, &self.source);
            oldest = oldest.min(txn.commit_ts);
            newest = newest.max(txn.commit_ts);
        }
        if let Some(span) = fill_span(oldest, newest) {
            self.metrics.batch_fill.record(span, &self.source);
        }
    }

    /// A batch of `changes` became durable.
    fn emitted(&self, changes: usize) {
        self.metrics.changes.add(changes as u64, &self.source);
        self.metrics
            .batch_events
            .record(changes as f64, &self.source);
    }

    /// Time from receipt until one batch was durable (or failed): convert, register schemas and
    /// the emit, including any wait behind earlier in-flight emits.
    fn finished(&self, started: Instant) {
        self.metrics
            .batch_duration
            .record(started.elapsed().as_secs_f64(), &self.source);
    }
}

/// The batch fill time in seconds: newest minus oldest commit timestamp (microseconds). `None`
/// when no change carried a timestamp (`oldest > newest`).
fn fill_span(oldest: i64, newest: i64) -> Option<f64> {
    (oldest <= newest).then(|| newest.saturating_sub(oldest) as f64 / 1_000_000.0)
}

/// One dispatched write's emit, shared by every result that waits for it. Resolves once the
/// batch is durable or failed.
type Emitted = Shared<BoxFuture<'static, Result<(), Arc<LogError>>>>;

/// Reports a streaming write's result to etl.
pub(crate) type Reply = Box<dyn FnOnce(EtlResult<DestinationWriteStatus>) + Send>;

/// The emits dispatched but not yet known durable, and the result policy's state. Shared by
/// every clone of a destination and across the pipelines of one source run, so a new pipeline
/// first settles what the last one left in flight.
#[derive(Default)]
pub(crate) struct InFlight {
    /// Dispatched emits by write sequence number, oldest first. An entry leaves once it resolved
    /// `Ok` and is at the front; a failed one stays until the drain before the next write.
    writes: Mutex<VecDeque<(u64, Emitted)>>,
    next_seq: AtomicU64,
    /// A result reported an error: the next write first waits for every emit, then resets the
    /// emitter.
    failed: AtomicBool,
    /// Consecutive results reported `Accepted`.
    accepted_in_a_row: AtomicU32,
    /// The tasks that report results.
    results: Mutex<JoinSet<()>>,
    /// Serialises a write's recover and dispatch with an [`IdleRecovery`]. Uncontended unless
    /// the backfill manager recovers.
    gate: tokio::sync::Mutex<()>,
}

impl InFlight {
    /// Make the next write drain and reset first, as after a reported error.
    pub(crate) fn require_reset(&self) {
        self.failed.store(true, Ordering::SeqCst);
    }

    fn writes(&self) -> std::sync::MutexGuard<'_, VecDeque<(u64, Emitted)>> {
        self.writes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn up_to(&self, seq: u64) -> Vec<Emitted> {
        self.writes()
            .iter()
            .filter(|(s, _)| *s <= seq)
            .map(|(_, w)| w.clone())
            .collect()
    }

    fn all(&self) -> Vec<Emitted> {
        self.writes().iter().map(|(_, w)| w.clone()).collect()
    }

    /// Drop the leading writes that resolved `Ok`.
    fn prune(&self) {
        let mut writes = self.writes();
        while let Some((_, front)) = writes.front() {
            if !matches!(front.clone().now_or_never(), Some(Ok(()))) {
                break;
            }
            writes.pop_front();
        }
    }

    /// Every dispatched stream write resolved `Ok`, no error is pending a recover and no result
    /// is still being reported.
    fn idle(&self) -> bool {
        if self.failed.load(Ordering::SeqCst) {
            return false;
        }
        let resolved = self
            .writes()
            .iter()
            .all(|(_, w)| matches!(w.clone().now_or_never(), Some(Ok(()))));
        let mut results = self.results.lock().unwrap_or_else(PoisonError::into_inner);
        while results.try_join_next().is_some() {}
        resolved && results.is_empty()
    }

    fn spawn_result(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut results = self.results.lock().unwrap_or_else(PoisonError::into_inner);
        while results.try_join_next().is_some() {}
        results.spawn(task);
    }

    /// Decide write `seq`'s result (see [`WalleDestination::submit`]).
    async fn settle(
        &self,
        seq: u64,
        durability: WriteEventsDurability,
        max_in_flight: u32,
    ) -> EtlResult<DestinationWriteStatus> {
        let defer = durability == WriteEventsDurability::MayDefer
            && self.accepted_in_a_row.load(Ordering::SeqCst) + 1 < max_in_flight;
        let unresolved = if defer { max_in_flight as usize - 1 } else { 0 };
        let status = match wait_until_unresolved(self.up_to(seq), unresolved).await {
            Err(e) => {
                self.failed.store(true, Ordering::SeqCst);
                self.accepted_in_a_row.store(0, Ordering::SeqCst);
                Err(emit_error(&e))
            }
            Ok(()) if defer => {
                self.accepted_in_a_row.fetch_add(1, Ordering::SeqCst);
                Ok(DestinationWriteStatus::Accepted)
            }
            Ok(()) => {
                self.accepted_in_a_row.store(0, Ordering::SeqCst);
                Ok(DestinationWriteStatus::Durable)
            }
        };
        self.prune();
        status
    }
}

/// Wait until at most `unresolved` of `writes` are still in flight; `Err` as soon as one failed.
async fn wait_until_unresolved(
    writes: Vec<Emitted>,
    unresolved: usize,
) -> Result<(), Arc<LogError>> {
    let mut pending: FuturesUnordered<Emitted> = writes.into_iter().collect();
    while pending.len() > unresolved {
        if let Some(Err(e)) = pending.next().await {
            return Err(e);
        }
    }
    for write in pending.iter() {
        if let Some(Err(e)) = write.clone().now_or_never() {
            return Err(e);
        }
    }
    Ok(())
}

/// Resets the run's emitter outside a stream write, for the backfill manager: a failed chunk
/// emit poisons the emitter shared with the stream, but only a failed stream result makes the
/// next write recover, so on an idle stream nothing would.
///
/// It recovers only while the stream is idle — every dispatched stream write resolved `Ok`
/// and no result is still being reported — holding the gate a write takes for its recover and
/// dispatch, so no write is dispatched meanwhile. Then every stream emit is durable and none
/// needs replaying, and the destination's own recover is exactly what remains: pause the
/// reconciler (no chunk is inserted, the frontier rolls back), await the chunk emits in flight,
/// reset the emitter, resume. With a stream write unresolved it does nothing and leaves the
/// recover to the next write, which sees that write's failure.
pub(crate) struct IdleRecovery {
    in_flight: Arc<InFlight>,
    emitter: Arc<dyn Emitter>,
    reconciler: Arc<Reconciler>,
}

impl IdleRecovery {
    pub(crate) fn new(
        in_flight: Arc<InFlight>,
        emitter: Arc<dyn Emitter>,
        reconciler: Arc<Reconciler>,
    ) -> Self {
        Self {
            in_flight,
            emitter,
            reconciler,
        }
    }

    /// Recover unless the reconciler already recovered past `seen` (then `true` at once).
    /// `false` when the stream is not idle.
    pub(crate) async fn recover(&self, seen: u64) -> bool {
        let _gate = self.in_flight.gate.lock().await;
        if self.reconciler.recoveries() > seen {
            return true;
        }
        if !self.in_flight.idle() {
            return false;
        }
        let chunks = self.reconciler.pause();
        futures::future::join_all(chunks).await;
        self.emitter.reset();
        self.reconciler.resume();
        true
    }
}

/// Converts each streamed batch into changes and dispatches its emit, reporting the result to
/// etl once the result policy allows (see [`WalleDestination::submit`]). `Durable` is only ever
/// reported once this write and every earlier one are in the log, so etl never advances its slot
/// past changes the log lacks.
#[derive(Clone)]
pub(crate) struct WalleDestination {
    source_id: SourceId,
    emitter: Arc<dyn Emitter>,
    schemas: Arc<dyn SchemaRegistry>,
    /// Registered `schema_version` per column set.
    versions: Arc<Mutex<HashMap<SchemaCacheKey, u32>>>,
    /// Per table, the column set of its last stamped change. A change with another one is a
    /// sighting of that column set and is registered, even when its version is cached, so the
    /// registry records where the stream last switched to it (see [`crate::union::replayable`]).
    current: Arc<Mutex<HashMap<TableId, SchemaCacheKey>>>,
    /// The open transaction, from its `Begin` until its `Commit`. etl may split one transaction
    /// across several `write_events` calls.
    open_txn: Arc<Mutex<Option<Txn>>>,
    /// Per table, the columns the seeded union decodes as `text` only by its type fallback; they
    /// are registered with the fact `"fallback": true` (see [`crate::union`]).
    text_fallback: Arc<HashMap<TableId, BTreeSet<String>>>,
    recorder: Recorder,
    in_flight: Arc<InFlight>,
    /// Most writes whose emits may be unresolved, and most results in a row not yet durable.
    max_in_flight: u32,
    /// How long [`Destination::shutdown`] waits for in-flight emits.
    drain_timeout: Duration,
    /// Puts backfill chunks into the dispatch order: every batch is recorded and dispatched
    /// under its lock. Shared across the pipelines of one source run.
    reconciler: Option<Arc<Reconciler>>,
    stream_schemas: Arc<StreamSchemas>,
}

impl WalleDestination {
    pub(crate) fn new(
        source_id: SourceId,
        emitter: Arc<dyn Emitter>,
        schemas: Arc<dyn SchemaRegistry>,
    ) -> Self {
        Self {
            recorder: Recorder::noop(&source_id),
            source_id,
            emitter,
            schemas,
            versions: Arc::new(Mutex::new(HashMap::new())),
            current: Arc::new(Mutex::new(HashMap::new())),
            open_txn: Arc::new(Mutex::new(None)),
            text_fallback: Arc::default(),
            in_flight: Arc::default(),
            max_in_flight: 1,
            drain_timeout: Duration::from_millis(
                etl::config::PipelineConfig::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
            ),
            reconciler: None,
            stream_schemas: Arc::default(),
        }
    }

    /// Dispatch every batch through `reconciler`, which must wrap this destination's emitter.
    pub(crate) fn with_reconciler(mut self, reconciler: Arc<Reconciler>) -> Self {
        self.reconciler = Some(reconciler);
        self
    }

    /// Record the schema each table was last decoded with into `stream_schemas`.
    pub(crate) fn with_stream_schemas(mut self, stream_schemas: Arc<StreamSchemas>) -> Self {
        self.stream_schemas = stream_schemas;
        self
    }

    /// At most `max_in_flight` (at least 1) writes in flight; 1 reports every write `Durable`
    /// after its own emit.
    pub(crate) fn with_max_in_flight(mut self, max_in_flight: u32) -> Self {
        self.max_in_flight = max_in_flight.max(1);
        self
    }

    /// Share `in_flight` with earlier destinations of the same emitter.
    pub(crate) fn with_in_flight(mut self, in_flight: Arc<InFlight>) -> Self {
        self.in_flight = in_flight;
        self
    }

    pub(crate) fn with_drain_timeout(mut self, drain_timeout: Duration) -> Self {
        self.drain_timeout = drain_timeout;
        self
    }

    pub(crate) fn with_recorder(mut self, recorder: Recorder) -> Self {
        self.recorder = recorder;
        self
    }

    pub(crate) fn with_text_fallback(
        mut self,
        text_fallback: HashMap<TableId, BTreeSet<String>>,
    ) -> Self {
        self.text_fallback = Arc::new(text_fallback);
        self
    }

    /// The registered columns of `schema`, text-fallback columns marked.
    fn columns(&self, schema: &ReplicatedTableSchema) -> Vec<Column> {
        let mut columns = schema_columns(schema);
        if let Some(fallback) = self.text_fallback.get(&schema.id()) {
            for column in columns.iter_mut().filter(|c| fallback.contains(&c.name)) {
                if let Some(facts) = column.source.as_object_mut() {
                    facts.insert(TEXT_FALLBACK_FACT.to_owned(), serde_json::Value::Bool(true));
                }
            }
        }
        columns
    }

    /// Convert `events` in order, tracking transaction boundaries.
    fn convert<'a>(&self, events: &'a [Event]) -> Converted<'a> {
        let mut open_txn = self.open_txn.lock().unwrap_or_else(PoisonError::into_inner);
        let mut converted = Converted {
            changes: Vec::with_capacity(events.len()),
            commit_end_lsn: None,
            moved_keys: Vec::new(),
        };
        for event in events {
            match event {
                Event::Begin(begin) => *open_txn = Some(txn_from_begin(begin)),
                Event::Commit(commit) => {
                    *open_txn = None;
                    let end = u64::from(commit.end_lsn);
                    converted.commit_end_lsn = converted.commit_end_lsn.max(Some(end));
                }
                other => {
                    let ctx = ChangeContext {
                        source_id: self.source_id.clone(),
                        txn: open_txn.clone(),
                    };
                    if let Some(old) = convert_event(other, &ctx, &mut converted.changes) {
                        let idx = converted.changes.len() - 1;
                        let change = &mut converted.changes[idx].0;
                        converted
                            .moved_keys
                            .push((idx, group_key_with(change, old)));
                    }
                }
            }
        }
        converted
    }

    /// Set `schema_version` on every change. Each change whose table's previous change used
    /// another column set (or none yet) is registered: a new column set gets its version, a known
    /// one its new last position. The registrations are committed before the caller emits, so a
    /// durable change always resolves.
    async fn stamp_versions(
        &self,
        changes: &mut [(Change, &ReplicatedTableSchema)],
    ) -> Result<(), SchemaError> {
        let keys: Vec<SchemaCacheKey> = changes.iter().map(|(_, s)| cache_key(s)).collect();
        // Per table, the index of its last change in this batch.
        let mut last: HashMap<TableId, usize> = HashMap::new();
        let mut sightings = Vec::new();
        {
            let current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
            for (idx, key) in keys.iter().enumerate() {
                let table = key.0;
                let previous = last.get(&table).map(|&i| &keys[i]).or(current.get(&table));
                if previous != Some(key) {
                    sightings.push(idx);
                }
                last.insert(table, idx);
            }
        }
        for &idx in &sightings {
            let (change, schema) = &changes[idx];
            let registered = self
                .schemas
                .register(NewSchema {
                    source_id: self.source_id.clone(),
                    namespace: change.namespace.clone(),
                    table: change.table.clone(),
                    columns: self.columns(schema),
                    first_position: change.position.clone(),
                })
                .await?;
            if registered.created {
                self.recorder.registration(&change.table);
            }
            self.versions
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(keys[idx].clone(), registered.version);
        }
        // Every key is cached now: each is either a sighting just registered or the table's
        // current column set, registered by an earlier batch.
        let cache = self.versions.lock().unwrap_or_else(PoisonError::into_inner);
        for ((change, _), key) in changes.iter_mut().zip(&keys) {
            change.schema_version = cache[key];
        }
        drop(cache);
        // Once every registration of the batch succeeded; in sighting order, so each table ends
        // with the column set of its last change.
        for idx in sightings {
            let (change, schema) = &changes[idx];
            self.stream_schemas.set(
                &change.namespace,
                &change.table,
                schema,
                change.schema_version,
            );
        }
        let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        for (table, idx) in last {
            current.insert(table, keys[idx].clone());
        }
        Ok(())
    }

    /// Dispatch one streaming write and report its result through `reply`.
    ///
    /// Inline, in order: after a reported error, wait for every in-flight emit and reset the
    /// emitter (any later write is etl's replay from its last durable checkpoint, and each
    /// partition holds a prefix of the dispatched batches, so replay dedupe skips exactly what
    /// landed); convert; register schemas; dispatch the emit. Then a task reports write `k`:
    ///
    /// - `RequireDurable` (including an empty barrier): once every write up to `k` is durable,
    ///   `Durable`.
    /// - `MayDefer`, while fewer than `max_in_flight - 1` results in a row were `Accepted`: once at
    ///   most `max_in_flight - 1` writes up to `k` are unresolved, `Accepted`. Otherwise as
    ///   `RequireDurable`. This bounds both in-flight batches and ack staleness to `max_in_flight`.
    /// - `Err` as soon as any write up to `k` failed.
    pub(crate) async fn submit(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        reply: Reply,
    ) {
        let gate = self.in_flight.gate.lock().await;
        self.recover().await;
        let seq = self.in_flight.next_seq.fetch_add(1, Ordering::SeqCst);
        if let Err(e) = self.dispatch(&events, seq).await {
            self.in_flight.require_reset();
            self.in_flight.accepted_in_a_row.store(0, Ordering::SeqCst);
            drop(gate);
            reply(Err(e));
            return;
        }
        drop(gate);
        let in_flight = Arc::clone(&self.in_flight);
        let max_in_flight = self.max_in_flight;
        self.in_flight.spawn_result(async move {
            let status = in_flight.settle(seq, durability, max_in_flight).await;
            reply(status);
        });
    }

    /// After a reported error, wait for every in-flight emit, then reset the emitter.
    ///
    /// With a reconciler, it is paused first (no chunk is inserted until the reset, and the
    /// frontier rolls back, since etl replays every commit not known durable), and the chunk emits
    /// in flight are awaited too: a chunk's appends share the emitter's chains, and a reset is only
    /// valid once every dispatched emit resolved.
    async fn recover(&self) {
        if !self.in_flight.failed.load(Ordering::SeqCst) {
            return;
        }
        let chunks = self
            .reconciler
            .as_ref()
            .map(|r| r.pause())
            .unwrap_or_default();
        // Results of an earlier pipeline that went away are never reported.
        drop(std::mem::take(
            &mut *self
                .in_flight
                .results
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        ));
        futures::future::join(
            futures::future::join_all(self.in_flight.all()),
            futures::future::join_all(chunks),
        )
        .await;
        self.emitter.reset();
        self.in_flight.writes().clear();
        self.in_flight.accepted_in_a_row.store(0, Ordering::SeqCst);
        self.in_flight.failed.store(false, Ordering::SeqCst);
        if let Some(reconciler) = &self.reconciler {
            reconciler.resume();
        }
    }

    /// Convert, register schemas and dispatch the emit as write `seq`. A batch with changes runs
    /// in span `walle.source.batch` (its emit too); when that span is sampled, each change carries
    /// its `traceparent`.
    async fn dispatch(&self, events: &[Event], seq: u64) -> EtlResult<()> {
        let started = Instant::now();
        let converted = self.convert(events);
        if converted.changes.is_empty() {
            // A batch of only a `Commit` (etl split its transaction) still moves the frontier.
            if let (Some(reconciler), Some(lsn)) = (&self.reconciler, converted.commit_end_lsn) {
                let batch = StreamBatch {
                    changes: Vec::new(),
                    commit_end_lsn: Some(lsn),
                    moved_keys: Vec::new(),
                };
                drop(reconciler.dispatch_stream(batch, |_| futures::future::ok(()).boxed()));
            }
            return Ok(());
        }
        let span = tracing::info_span!(
            "walle.source.batch",
            source = %self.source_id,
            events = converted.changes.len()
        );
        self.dispatch_changes(converted, started, seq)
            .instrument(span)
            .await
    }

    async fn dispatch_changes(
        &self,
        converted: Converted<'_>,
        started: Instant,
        seq: u64,
    ) -> EtlResult<()> {
        let Converted {
            mut changes,
            commit_end_lsn,
            moved_keys,
        } = converted;
        // One check per batch; an unsampled batch allocates nothing per change.
        if let Some(traceparent) = current_traceparent() {
            for (change, _) in &mut changes {
                change.trace = Some(traceparent.clone());
            }
        }
        self.recorder.received(changes.iter().map(|(c, _)| c));
        let count = changes.len();
        if let Err(e) = self.stamp_versions(&mut changes).await {
            self.recorder.finished(started);
            return Err(schema_error(e));
        }
        let changes: Vec<Change> = changes.into_iter().map(|(c, _)| c).collect();
        // Recorded into the reconciler's windows and dispatched under one lock, so no chunk is
        // inserted between the two.
        let emit = match &self.reconciler {
            Some(reconciler) => reconciler.dispatch_stream(
                StreamBatch {
                    changes,
                    commit_end_lsn,
                    moved_keys,
                },
                |batch| self.emitter.dispatch(batch),
            ),
            None => self.emitter.dispatch(changes),
        };
        let recorder = self.recorder.clone();
        let task = tokio::spawn(
            async move {
                let result = emit.await;
                if result.is_ok() {
                    recorder.emitted(count);
                }
                recorder.finished(started);
                result.map_err(Arc::new)
            }
            .in_current_span(),
        );
        let emitted = async move {
            task.await
                .unwrap_or_else(|e| Err(Arc::new(LogError::Backend(Box::new(e)))))
        }
        .boxed()
        .shared();
        self.in_flight.writes().push_back((seq, emitted));
        Ok(())
    }

    /// Wait up to `bound` for every in-flight emit (the reconciler's chunk emits too) and the
    /// results waiting on them; then stop reporting, so a write unresolved at the bound is never
    /// reported.
    pub(crate) async fn shutdown_within(&self, bound: Duration) -> EtlResult<()> {
        let writes = self.in_flight.all();
        let chunks = self
            .reconciler
            .as_ref()
            .map(|r| r.in_flight())
            .unwrap_or_default();
        let mut results = std::mem::take(
            &mut *self
                .in_flight
                .results
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let drained = tokio::time::timeout(bound, async {
            futures::future::join(
                futures::future::join_all(writes),
                futures::future::join_all(chunks),
            )
            .await;
            while results.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            tracing::warn!(
                source = %self.source_id,
                "log emits still in flight at shutdown; they are not acknowledged and replay on restart"
            );
        }
        results.abort_all();
        Ok(())
    }

    /// Submit `events` as a required-durable write and wait for its result.
    #[cfg(test)]
    async fn write<const N: usize>(&self, events: [Event; N]) -> EtlResult<DestinationWriteStatus> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.submit(
            events.into(),
            WriteEventsDurability::RequireDurable,
            Box::new(move |result| {
                let _ = tx.send(result);
            }),
        )
        .await;
        rx.await.expect("result reported")
    }
}

fn schema_error(err: SchemaError) -> EtlError {
    // The registry only fails on backend errors, which are transient: etl retries the batch.
    etl_error!(
        ErrorKind::DestinationConnectionFailed,
        "Registering a table schema failed",
        err
    )
}

fn emit_error(err: &LogError) -> EtlError {
    // A backend failure, an append skipped behind one, and an append refused because the reader's
    // lease is gone (distributed mode: the supervisor stops the source on the loss) are transient
    // (etl retries); fencing and the rest need intervention. None acknowledges the position.
    let kind = match err {
        LogError::Backend(_) | LogError::Poisoned { .. } | LogError::LeaseLost { .. } => {
            ErrorKind::DestinationConnectionFailed
        }
        _ => ErrorKind::DestinationError,
    };
    etl_error!(kind, "Appending changes to the walle log failed", err)
}

impl Destination for WalleDestination {
    fn name() -> &'static str {
        "walle"
    }

    async fn drop_table_for_copy(
        &self,
        _replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        async_result.send(Ok(()));
        Ok(())
    }

    async fn write_table_rows(
        &self,
        _replicated_table_schema: &ReplicatedTableSchema,
        _batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        // etl sends one empty write per table even when its copy is skipped; there is nothing to
        // persist for it.
        if table_rows.is_empty() {
            async_result.send(Ok(DestinationWriteStatus::Durable));
        } else {
            async_result.send(Err(etl_error!(
                ErrorKind::DestinationError,
                "initial copy is disabled"
            )));
        }
        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        self.submit(
            events,
            durability,
            Box::new(move |result| async_result.send(result)),
        )
        .await;
        Ok(())
    }

    async fn shutdown(&self) -> EtlResult<()> {
        self.shutdown_within(self.drain_timeout).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use etl::{
        data::{Cell, TableRow},
        event::{BeginEvent, CommitEvent, InsertEvent, TruncateEvent},
        schema::{ColumnSchema, PgLsn, TableName, TableSchema, Type},
    };
    use walle_core::{
        Position,
        schema::{Registered, TableSchema as RegisteredSchema},
    };
    use walle_testkit::MemorySchemaRegistry;

    use super::*;

    /// Counts registrations, optionally failing them.
    struct Registry {
        inner: MemorySchemaRegistry,
        registers: AtomicUsize,
        fail: bool,
    }

    impl Registry {
        fn new(fail: bool) -> Arc<Self> {
            Arc::new(Self {
                inner: MemorySchemaRegistry::new(),
                registers: AtomicUsize::new(0),
                fail,
            })
        }
    }

    #[async_trait]
    impl SchemaRegistry for Registry {
        async fn register(&self, schema: NewSchema) -> Result<Registered, SchemaError> {
            self.registers.fetch_add(1, Ordering::SeqCst);
            if self.fail {
                return Err(SchemaError::Backend("registry down".into()));
            }
            self.inner.register(schema).await
        }

        async fn get(
            &self,
            source: &SourceId,
            namespace: &str,
            table: &str,
            version: u32,
        ) -> Result<Option<Arc<RegisteredSchema>>, SchemaError> {
            self.inner.get(source, namespace, table, version).await
        }

        async fn history(&self, source: &SourceId) -> Result<Vec<RegisteredSchema>, SchemaError> {
            self.inner.history(source).await
        }

        async fn forget(
            &self,
            source: &SourceId,
            namespace: &str,
            table: &str,
        ) -> Result<u64, SchemaError> {
            self.inner.forget(source, namespace, table).await
        }
    }

    #[derive(Default)]
    struct Capture(Mutex<Vec<Change>>);

    impl Emitter for Capture {
        fn dispatch(&self, batch: Vec<Change>) -> walle_core::emit::EmitFuture {
            self.0.lock().unwrap().extend(batch);
            Box::pin(async { Ok(()) })
        }

        fn dispatch_as(&self, _writer: &str, batch: Vec<Change>) -> walle_core::emit::EmitFuture {
            self.dispatch(batch)
        }

        fn epoch(&self) -> u64 {
            1
        }

        fn fence(&self, _writers: &[&str]) -> walle_core::emit::EmitFuture {
            Box::pin(async { Ok(()) })
        }

        fn reset(&self) {}
    }

    fn table(id: u32, name: &str, columns: &[&str]) -> ReplicatedTableSchema {
        let columns = columns
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let col = ColumnSchema::new((*c).to_owned(), Type::INT8, -1, i as i32 + 1, false);
                if i == 0 { col.with_primary_key(1) } else { col }
            })
            .collect();
        ReplicatedTableSchema::all(Arc::new(TableSchema::new(
            TableId::new(id),
            TableName::new("public".to_owned(), name.to_owned()),
            columns,
        )))
    }

    fn insert(schema: &ReplicatedTableSchema, lsn: u64) -> Event {
        let width = schema.column_schemas().len();
        Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(lsn),
            tx_ordinal: 0,
            replicated_table_schema: schema.clone(),
            table_row: TableRow::new(vec![Cell::I64(1); width]),
        })
    }

    fn destination(registry: &Arc<Registry>, capture: &Arc<Capture>) -> WalleDestination {
        WalleDestination::new(SourceId::from("src"), capture.clone(), registry.clone())
    }

    #[tokio::test]
    async fn destination_registers_once_per_schema() {
        let registry = Registry::new(false);
        let capture = Arc::new(Capture::default());
        let dest = destination(&registry, &capture);
        let users = table(1, "users", &["id", "name"]);
        let orders = table(2, "orders", &["id"]);

        dest.write([insert(&users, 10), insert(&users, 11), insert(&orders, 12)])
            .await
            .unwrap();
        dest.write([insert(&users, 20), insert(&orders, 21)])
            .await
            .unwrap();
        // A truncate of a known table reuses its version too.
        dest.write([Event::Truncate(TruncateEvent {
            commit_lsn: PgLsn::from(30),
            tx_ordinal: 0,
            options: 0,
            truncated_tables: vec![users.clone()],
        })])
        .await
        .unwrap();

        assert_eq!(registry.registers.load(Ordering::SeqCst), 2);
        let changes = capture.0.lock().unwrap().clone();
        assert_eq!(changes.len(), 6);
        assert!(changes.iter().all(|c| c.schema_version == 1), "{changes:?}");
        let history = registry
            .inner
            .history(&SourceId::from("src"))
            .await
            .unwrap();
        let firsts: Vec<_> = history.iter().map(|s| s.first_position.clone()).collect();
        // `orders` sorts before `users`; each keeps the position of its first change.
        assert_eq!(
            firsts,
            [Position::postgres(12, 0), Position::postgres(10, 0)]
        );
    }

    #[tokio::test]
    async fn text_fallback_columns_are_registered_with_the_fallback_fact() {
        let registry = Registry::new(false);
        let capture = Arc::new(Capture::default());
        let dest = destination(&registry, &capture).with_text_fallback(HashMap::from([(
            TableId::new(1),
            BTreeSet::from(["name".to_owned()]),
        )]));
        let users = table(1, "users", &["id", "name"]);
        let orders = table(2, "orders", &["id", "name"]);
        dest.write([insert(&users, 10), insert(&orders, 11)])
            .await
            .unwrap();

        let history = registry
            .inner
            .history(&SourceId::from("src"))
            .await
            .unwrap();
        let facts = |table: &str| -> Vec<Option<bool>> {
            history
                .iter()
                .find(|s| s.table == table)
                .unwrap()
                .columns
                .iter()
                .map(|c| c.source.get(TEXT_FALLBACK_FACT).and_then(|v| v.as_bool()))
                .collect()
        };
        assert_eq!(facts("users"), [None, Some(true)]);
        assert_eq!(facts("orders"), [None, None]);
    }

    #[tokio::test]
    async fn changed_columns_register_a_new_version() {
        let registry = Registry::new(false);
        let capture = Arc::new(Capture::default());
        let dest = destination(&registry, &capture);
        let before = table(1, "users", &["id"]);
        let mut after = table(1, "users", &["id", "name"]);
        // Same table id, new snapshot and columns, as after a DDL change.
        let mut inner = after.inner().clone();
        inner.snapshot_id = SnapshotId::new(PgLsn::from(50), PgLsn::from(49));
        after = ReplicatedTableSchema::all(Arc::new(inner));

        dest.write([insert(&before, 10), insert(&after, 60)])
            .await
            .unwrap();

        let versions: Vec<_> = capture
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.schema_version)
            .collect();
        assert_eq!(versions, [1, 2]);
    }

    /// A column set the stream switches back to (A, B, A) is registered again, so its version's
    /// last position records the switch; unchanged runs register nothing more.
    #[tokio::test]
    async fn a_column_set_sighted_again_is_registered_again() {
        let registry = Registry::new(false);
        let capture = Arc::new(Capture::default());
        let dest = destination(&registry, &capture);
        let a = table(1, "users", &["id", "name"]);
        let mut b = table(1, "users", &["id"]);
        let mut inner = b.inner().clone();
        inner.snapshot_id = SnapshotId::new(PgLsn::from(15), PgLsn::from(14));
        b = ReplicatedTableSchema::all(Arc::new(inner));

        dest.write([insert(&a, 10), insert(&a, 11), insert(&b, 20)])
            .await
            .unwrap();
        dest.write([insert(&b, 21), insert(&a, 30), insert(&a, 31)])
            .await
            .unwrap();

        assert_eq!(registry.registers.load(Ordering::SeqCst), 3);
        let versions: Vec<_> = capture
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.schema_version)
            .collect();
        assert_eq!(versions, [1, 1, 2, 2, 1, 1]);
        let history = registry
            .inner
            .history(&SourceId::from("src"))
            .await
            .unwrap();
        let positions: Vec<_> = history
            .iter()
            .map(|s| (s.version, s.first_position.clone(), s.last_position.clone()))
            .collect();
        assert_eq!(
            positions,
            [
                (1, Position::postgres(10, 0), Position::postgres(30, 0)),
                (2, Position::postgres(20, 0), Position::postgres(20, 0)),
            ]
        );
    }

    #[test]
    fn fill_span_is_newest_minus_oldest_commit() {
        assert_eq!(fill_span(1_000_000, 1_030_000), Some(0.03));
        assert_eq!(fill_span(5, 5), Some(0.0));
        assert_eq!(fill_span(i64::MAX, i64::MIN), None);
    }

    #[tokio::test]
    async fn destination_records_batch_metrics() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let registry = Registry::new(false);
        let capture = Arc::new(Capture::default());
        let dest = destination(&registry, &capture).with_recorder(Recorder::new(
            SourceMetrics::new(&metrics.meter()),
            &SourceId::from("src"),
        ));
        let users = table(1, "users", &["id", "name"]);
        let orders = table(2, "orders", &["id"]);
        // The transaction committed two seconds ago (Postgres epoch microseconds).
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64;
        let timestamp = now - 2_000_000 - crate::convert::pg_micros_to_unix_micros(0);
        let events = [
            Event::Begin(BeginEvent {
                commit_lsn: PgLsn::from(9),
                tx_ordinal: 0,
                timestamp,
                xid: 5,
            }),
            insert(&users, 10),
            insert(&users, 11),
            insert(&orders, 12),
            Event::Commit(CommitEvent {
                commit_lsn: PgLsn::from(9),
                tx_ordinal: 4,
                flags: 0,
                end_lsn: PgLsn::from(13),
                timestamp,
            }),
        ];
        dest.write(events).await.unwrap();
        // Nothing to convert: not a batch.
        dest.write([]).await.unwrap();

        let snap = metrics.collect().await;
        let src = [("source", "src")];
        assert_eq!(snap.counter("walle.source.changes", &src), Some(3.0));
        assert_eq!(
            snap.histogram_count("walle.source.batch.events", &src),
            Some(1)
        );
        assert_eq!(
            snap.histogram_sum("walle.source.batch.events", &src),
            Some(3.0)
        );
        assert_eq!(
            snap.histogram_count("walle.source.batch.duration", &src),
            Some(1)
        );
        assert_eq!(
            snap.histogram_count("walle.source.receive.latency", &src),
            Some(3)
        );
        let latency = snap
            .histogram_sum("walle.source.receive.latency", &src)
            .unwrap();
        assert!((6.0..9.0).contains(&latency), "latency sum {latency}");
        for table in ["users", "orders"] {
            assert_eq!(
                snap.counter(
                    "walle.schema.registrations",
                    &[("source", "src"), ("table", table)]
                ),
                Some(1.0),
                "{table}"
            );
        }
    }

    #[tokio::test]
    async fn restart_is_recorded_with_its_reason() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let recorder = Recorder::new(SourceMetrics::new(&metrics.meter()), &SourceId::from("src"));
        recorder.restart_for_schema_change();
        let snap = metrics.collect().await;
        assert_eq!(
            snap.counter(
                "walle.source.restarts",
                &[("source", "src"), ("reason", "schema_change")]
            ),
            Some(1.0)
        );
    }

    /// A destination whose registry already holds the schemas (as after a restart) records no
    /// registrations, and a failed emit counts no changes.
    #[tokio::test]
    async fn repeat_registration_and_failed_emit_are_not_counted() {
        struct Failing;
        impl Emitter for Failing {
            fn dispatch(&self, _: Vec<Change>) -> walle_core::emit::EmitFuture {
                Box::pin(async { Err(LogError::Backend("down".into())) })
            }

            fn dispatch_as(
                &self,
                _writer: &str,
                batch: Vec<Change>,
            ) -> walle_core::emit::EmitFuture {
                self.dispatch(batch)
            }

            fn epoch(&self) -> u64 {
                1
            }

            fn fence(&self, _writers: &[&str]) -> walle_core::emit::EmitFuture {
                Box::pin(async { Ok(()) })
            }

            fn reset(&self) {}
        }
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let registry = Registry::new(false);
        let users = table(1, "users", &["id"]);
        let recorder =
            || Recorder::new(SourceMetrics::new(&metrics.meter()), &SourceId::from("src"));
        // First start registers; a second destination (re-seed) finds it registered.
        let first = destination(&registry, &Arc::new(Capture::default())).with_recorder(recorder());
        first.write([insert(&users, 10)]).await.unwrap();
        let again = WalleDestination::new(SourceId::from("src"), Arc::new(Failing), registry)
            .with_recorder(recorder());
        again.write([insert(&users, 11)]).await.unwrap_err();

        let snap = metrics.collect().await;
        let src = [("source", "src")];
        assert_eq!(snap.counter("walle.schema.registrations", &src), Some(1.0));
        assert_eq!(snap.counter("walle.source.changes", &src), Some(1.0));
        assert_eq!(
            snap.histogram_count("walle.source.batch.events", &src),
            Some(1)
        );
        assert_eq!(
            snap.histogram_count("walle.source.batch.duration", &src),
            Some(2)
        );
    }

    /// Writes two batches of two changes under a capture sampling at `ratio`; returns the
    /// emitted changes and the finished spans.
    async fn traced_write(ratio: f64) -> (Vec<Change>, Vec<walle_telemetry::testing::SpanData>) {
        let traces = walle_telemetry::testing::TraceCapture::new(ratio);
        // With a single registered dispatcher, tracing computes a callsite's interest from the
        // global default only, so a test on another thread hitting the batch span first would
        // cache it as disabled. A second live dispatcher makes it consult every one.
        let _second = tracing::Dispatch::new(traces.subscriber());
        let _guard = tracing::subscriber::set_default(traces.subscriber());
        let registry = Registry::new(false);
        let capture = Arc::new(Capture::default());
        let dest = destination(&registry, &capture);
        let users = table(1, "users", &["id"]);
        dest.write([insert(&users, 10), insert(&users, 11)])
            .await
            .unwrap();
        dest.write([insert(&users, 20), insert(&users, 21)])
            .await
            .unwrap();
        let changes = capture.0.lock().unwrap().clone();
        (changes, traces.finished_spans())
    }

    #[tokio::test]
    async fn sampled_batch_stamps_traceparent_on_changes() {
        let (changes, spans) = traced_write(1.0).await;
        let batches: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "walle.source.batch")
            .collect();
        assert_eq!(batches.len(), 2, "{spans:?}");
        for (pair, span) in changes.chunks(2).zip(&batches) {
            let context = &span.span_context;
            let expected = format!("00-{}-{}-01", context.trace_id(), context.span_id());
            for change in pair {
                assert_eq!(change.trace.as_deref(), Some(expected.as_str()));
            }
        }
        let attributes: Vec<String> = batches[0]
            .attributes
            .iter()
            .map(|kv| format!("{}={}", kv.key, kv.value))
            .collect();
        assert!(
            attributes.contains(&"source=src".to_owned()),
            "{attributes:?}"
        );
        assert!(
            attributes.contains(&"events=2".to_owned()),
            "{attributes:?}"
        );
    }

    #[tokio::test]
    async fn unsampled_batch_leaves_trace_none() {
        let (changes, spans) = traced_write(0.0).await;
        assert_eq!(changes.len(), 4);
        assert!(changes.iter().all(|c| c.trace.is_none()), "{changes:?}");
        assert!(spans.is_empty(), "{spans:?}");
    }

    #[tokio::test]
    async fn registry_failure_fails_the_write_without_emitting() {
        let registry = Registry::new(true);
        let capture = Arc::new(Capture::default());
        let dest = destination(&registry, &capture);

        let err = dest
            .write([insert(&table(1, "users", &["id"]), 10)])
            .await
            .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DestinationConnectionFailed);
        assert!(capture.0.lock().unwrap().is_empty());
    }

    type Release = tokio::sync::oneshot::Sender<Result<(), LogError>>;

    /// Holds every dispatched emit until the test releases it with a result.
    #[derive(Default)]
    struct Held {
        pending: Mutex<Vec<Option<Release>>>,
        resets: AtomicUsize,
    }

    impl Held {
        fn dispatched(&self) -> usize {
            self.pending.lock().unwrap().len()
        }

        fn release(&self, index: usize, result: Result<(), LogError>) {
            let tx = self.pending.lock().unwrap()[index]
                .take()
                .expect("released once");
            tx.send(result).expect("emit still awaited");
        }
    }

    impl Emitter for Held {
        fn dispatch(&self, _batch: Vec<Change>) -> walle_core::emit::EmitFuture {
            let (tx, rx) = tokio::sync::oneshot::channel();
            self.pending.lock().unwrap().push(Some(tx));
            Box::pin(async move { rx.await.expect("released") })
        }

        fn dispatch_as(&self, _writer: &str, batch: Vec<Change>) -> walle_core::emit::EmitFuture {
            self.dispatch(batch)
        }

        fn epoch(&self) -> u64 {
            1
        }

        fn fence(&self, _writers: &[&str]) -> walle_core::emit::EmitFuture {
            Box::pin(async { Ok(()) })
        }

        fn reset(&self) {
            self.resets.fetch_add(1, Ordering::SeqCst);
        }
    }

    type Reply = tokio::sync::oneshot::Receiver<EtlResult<DestinationWriteStatus>>;

    fn held(max_in_flight: u32) -> (WalleDestination, Arc<Held>) {
        let emitter = Arc::new(Held::default());
        let dest =
            WalleDestination::new(SourceId::from("src"), emitter.clone(), Registry::new(false))
                .with_max_in_flight(max_in_flight);
        (dest, emitter)
    }

    async fn submit(
        dest: &WalleDestination,
        events: Vec<Event>,
        durability: WriteEventsDurability,
    ) -> Reply {
        let (tx, rx) = tokio::sync::oneshot::channel();
        dest.submit(
            events,
            durability,
            Box::new(move |result| {
                let _ = tx.send(result);
            }),
        )
        .await;
        rx
    }

    /// `reply` is still unsent after a short wait.
    async fn assert_pending(reply: &mut Reply) {
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            matches!(
                reply.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "result sent early"
        );
    }

    async fn status(reply: Reply) -> DestinationWriteStatus {
        tokio::time::timeout(Duration::from_secs(5), reply)
            .await
            .expect("result within 5s")
            .expect("result sent")
            .expect("write succeeded")
    }

    fn users_insert(lsn: u64) -> Vec<Event> {
        vec![insert(&table(1, "users", &["id"]), lsn)]
    }

    #[tokio::test]
    async fn max_in_flight_one_reports_durable_after_each_emit() {
        let (dest, emitter) = held(1);
        for (i, lsn) in [10, 20].into_iter().enumerate() {
            let mut reply = submit(&dest, users_insert(lsn), WriteEventsDurability::MayDefer).await;
            assert_eq!(emitter.dispatched(), i + 1, "dispatched before the result");
            assert_pending(&mut reply).await;
            emitter.release(i, Ok(()));
            assert_eq!(status(reply).await, DestinationWriteStatus::Durable);
        }
    }

    /// The idle recover does nothing while a stream write is unresolved (that write recovers),
    /// and recovers (pause, await chunk emits, reset, resume) once every write resolved.
    #[tokio::test]
    async fn idle_recover_is_refused_while_a_stream_write_is_unresolved() {
        let (dest, emitter) = held(1);
        let in_flight: Arc<InFlight> = Arc::default();
        let reconciler = Arc::new(Reconciler::new(SourceId::from("src"), emitter.clone()));
        let dest = dest
            .with_in_flight(Arc::clone(&in_flight))
            .with_reconciler(Arc::clone(&reconciler));
        let recovery = IdleRecovery::new(in_flight, emitter.clone(), Arc::clone(&reconciler));

        let reply = submit(
            &dest,
            users_insert(10),
            WriteEventsDurability::RequireDurable,
        )
        .await;
        assert!(!recovery.recover(0).await, "a stream write is unresolved");
        assert_eq!(emitter.resets.load(Ordering::SeqCst), 0);
        assert_eq!(reconciler.recoveries(), 0);

        emitter.release(0, Ok(()));
        assert_eq!(status(reply).await, DestinationWriteStatus::Durable);
        assert!(recovery.recover(0).await);
        assert_eq!(emitter.resets.load(Ordering::SeqCst), 1);
        assert_eq!(reconciler.recoveries(), 1);
        // Already recovered past 0: nothing more.
        assert!(recovery.recover(0).await);
        assert_eq!(emitter.resets.load(Ordering::SeqCst), 1);

        // A failed stream write leaves the recover to the next write.
        let reply = submit(
            &dest,
            users_insert(20),
            WriteEventsDurability::RequireDurable,
        )
        .await;
        emitter.release(1, Err(LogError::Poisoned { writer: "w".into() }));
        assert!(reply.await.unwrap().is_err());
        assert!(!recovery.recover(1).await);
        assert_eq!(emitter.resets.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn max_in_flight_two_accepts_then_requires_durable() {
        let (dest, emitter) = held(2);
        let mut statuses = Vec::new();
        for round in 0..2 {
            let first = round * 2;
            // Accepted while its emit is still in flight.
            let reply = submit(&dest, users_insert(10), WriteEventsDurability::MayDefer).await;
            statuses.push(status(reply).await);
            // The next is Durable, and only once both emits resolved.
            let mut reply = submit(&dest, users_insert(20), WriteEventsDurability::MayDefer).await;
            assert_pending(&mut reply).await;
            emitter.release(first + 1, Ok(()));
            assert_pending(&mut reply).await;
            emitter.release(first, Ok(()));
            statuses.push(status(reply).await);
        }
        use DestinationWriteStatus::{Accepted, Durable};
        assert_eq!(statuses, [Accepted, Durable, Accepted, Durable]);
    }

    #[tokio::test]
    async fn require_durable_waits_for_all_in_flight() {
        let (dest, emitter) = held(4);
        for lsn in [10, 20] {
            let reply = submit(&dest, users_insert(lsn), WriteEventsDurability::MayDefer).await;
            assert_eq!(status(reply).await, DestinationWriteStatus::Accepted);
        }
        // An empty barrier covers both accepted writes.
        let mut reply = submit(&dest, vec![], WriteEventsDurability::RequireDurable).await;
        assert_pending(&mut reply).await;
        emitter.release(0, Ok(()));
        assert_pending(&mut reply).await;
        emitter.release(1, Ok(()));
        assert_eq!(status(reply).await, DestinationWriteStatus::Durable);
    }

    #[tokio::test]
    async fn write_after_reported_error_drains_and_resets() {
        let (dest, emitter) = held(2);
        let reply = submit(&dest, users_insert(10), WriteEventsDurability::MayDefer).await;
        assert_eq!(status(reply).await, DestinationWriteStatus::Accepted);
        let reply = submit(&dest, users_insert(20), WriteEventsDurability::MayDefer).await;
        emitter.release(
            1,
            Err(LogError::Poisoned {
                writer: "reader:src".into(),
            }),
        );
        let err = tokio::time::timeout(Duration::from_secs(5), reply)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DestinationConnectionFailed);

        // etl's replay: nothing is dispatched until the first emit resolved and the emitter reset.
        let (tx, reply) = tokio::sync::oneshot::channel();
        let replay = tokio::spawn({
            let dest = dest.clone();
            async move {
                dest.submit(
                    users_insert(10),
                    WriteEventsDurability::RequireDurable,
                    Box::new(move |result| {
                        let _ = tx.send(result);
                    }),
                )
                .await;
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(emitter.dispatched(), 2);
        assert_eq!(emitter.resets.load(Ordering::SeqCst), 0);
        emitter.release(0, Err(LogError::Backend("down".into())));
        tokio::time::timeout(Duration::from_secs(5), replay)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(emitter.resets.load(Ordering::SeqCst), 1);
        assert_eq!(emitter.dispatched(), 3);
        emitter.release(2, Ok(()));
        assert_eq!(status(reply).await, DestinationWriteStatus::Durable);
    }

    #[tokio::test]
    async fn shutdown_never_reports_unresolved_writes() {
        // An emit that resolves within the drain bound is reported.
        let (dest, emitter) = held(1);
        let reply = submit(&dest, users_insert(10), WriteEventsDurability::MayDefer).await;
        let shutdown = tokio::spawn({
            let dest = dest.clone();
            async move { dest.shutdown_within(Duration::from_secs(5)).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        emitter.release(0, Ok(()));
        assert_eq!(status(reply).await, DestinationWriteStatus::Durable);
        shutdown.await.unwrap().unwrap();

        // One still in flight at the bound is never reported.
        let (dest, emitter) = held(1);
        let reply = submit(&dest, users_insert(10), WriteEventsDurability::MayDefer).await;
        dest.shutdown_within(Duration::from_millis(50))
            .await
            .unwrap();
        let _ = emitter.pending.lock().unwrap()[0].take();
        let received = tokio::time::timeout(Duration::from_secs(5), reply)
            .await
            .expect("result channel closed");
        assert!(
            !matches!(received, Ok(Ok(DestinationWriteStatus::Durable))),
            "{received:?}"
        );
    }

    // --- The reconciler ------------------------------------------------------------------

    use crate::backfill::reconcile::{ChunkRow, Insert, Reconciler};
    use crate::backfill::snapshot::PgSnapshot;
    use etl::data::OldTableRow;
    use etl::event::UpdateEvent;
    use walle_core::{Op, Origin, Row, Value};

    /// An active reconciler with one window on `public.t` whose snapshot sees xids below 10.
    fn windowed(
        emitter: Arc<dyn Emitter>,
    ) -> (Arc<Reconciler>, crate::backfill::reconcile::WindowId) {
        let r = Arc::new(Reconciler::new(SourceId::from("src"), emitter));
        r.activate();
        r.set_floor(&PgSnapshot::parse("1:10:").unwrap());
        let w = r.open("public", "t");
        r.snapshot_taken(w, &PgSnapshot::parse("10:20:").unwrap())
            .unwrap();
        (r, w)
    }

    fn begin(xid: u32) -> Event {
        Event::Begin(BeginEvent {
            commit_lsn: PgLsn::from(90),
            tx_ordinal: 0,
            timestamp: 0,
            xid,
        })
    }

    fn commit(end: u64) -> Event {
        Event::Commit(CommitEvent {
            commit_lsn: PgLsn::from(end - 1),
            tx_ordinal: 9,
            flags: 0,
            end_lsn: PgLsn::from(end),
            timestamp: 0,
        })
    }

    fn insert_key(schema: &ReplicatedTableSchema, key: i64, lsn: u64) -> Event {
        Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(lsn),
            tx_ordinal: 1,
            replicated_table_schema: schema.clone(),
            table_row: TableRow::new(vec![Cell::I64(key)]),
        })
    }

    /// A chunk row of `public.t` for `key`.
    fn chunk_row(key: i64) -> ChunkRow {
        let change = Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "t".into(),
            op: Op::Read,
            key: Row(vec![Value::Int(key)]),
            before: None,
            after: Some(Row(vec![Value::Int(key)])),
            changed_cols: None,
            schema_version: 1,
            position: Position::postgres(0, 0),
            txn: None,
            origin: Origin::Backfill {
                backfill_id: "bf".into(),
                pipelines: None,
            },
            message: None,
            schema: None,
            trace: None,
            route: None,
        };
        ChunkRow {
            key: change.group_key(),
            change,
        }
    }

    #[track_caller]
    fn inserted(insert: Insert) -> (u64, u64) {
        match insert {
            Insert::Dispatched { rows, evicted, .. } => (rows, evicted),
            Insert::NotYet(_) => panic!("NotYet"),
            Insert::Closed(_) => panic!("Closed"),
        }
    }

    fn keys(changes: &[Change]) -> Vec<(Origin, Row)> {
        changes
            .iter()
            .map(|c| (c.origin.clone(), c.key.clone()))
            .collect()
    }

    #[tokio::test]
    async fn stream_batches_go_through_the_reconciler() {
        let capture = Arc::new(Capture::default());
        let (r, w) = windowed(capture.clone());
        let dest = destination(&Registry::new(false), &capture).with_reconciler(r.clone());
        let t = table(1, "t", &["id"]);
        // xid 25 is invisible in the window's snapshot: its key is recorded and evicted.
        dest.write([begin(25), insert_key(&t, 1, 95), commit(100)])
            .await
            .unwrap();
        assert_eq!(r.frontier(), 100);
        let (rows, evicted) =
            inserted(r.try_insert(w, vec![chunk_row(1), chunk_row(2)], 100, None));
        assert_eq!((rows, evicted), (1, 1));
        let changes = capture.0.lock().unwrap().clone();
        let chunk = Origin::Backfill {
            backfill_id: "bf".into(),
            pipelines: None,
        };
        // The stream batch was dispatched once, then the chunk's surviving row.
        assert_eq!(
            keys(&changes),
            [
                (Origin::Stream, Row(vec![Value::Int(1)])),
                (chunk, Row(vec![Value::Int(2)])),
            ]
        );
    }

    #[tokio::test]
    async fn commit_only_batch_moves_frontier() {
        let capture = Arc::new(Capture::default());
        let r = Arc::new(Reconciler::new(SourceId::from("src"), capture.clone()));
        let dest = destination(&Registry::new(false), &capture).with_reconciler(r.clone());
        let t = table(1, "t", &["id"]);
        // etl split the transaction: its changes in one batch, its commit in the next.
        dest.write([begin(5), insert_key(&t, 1, 95)]).await.unwrap();
        assert_eq!(r.frontier(), 0);
        assert_eq!(r.last_stream_position(), Some(Position::postgres(95, 1)));
        dest.write([commit(120)]).await.unwrap();
        assert_eq!(r.frontier(), 120);
        assert_eq!(
            capture.0.lock().unwrap().len(),
            1,
            "nothing more dispatched"
        );
    }

    /// An update that moved a row from key 1 to key 3 in an invisible transaction evicts the
    /// chunk's rows for both keys.
    #[tokio::test]
    async fn key_changing_update_records_the_old_key() {
        let capture = Arc::new(Capture::default());
        let (r, w) = windowed(capture.clone());
        let dest = destination(&Registry::new(false), &capture).with_reconciler(r.clone());
        let t = table(1, "t", &["id"]);
        let update = Event::Update(UpdateEvent {
            commit_lsn: PgLsn::from(95),
            tx_ordinal: 1,
            replicated_table_schema: t.clone(),
            updated_table_row: etl::data::UpdatedTableRow::Full(TableRow::new(vec![Cell::I64(3)])),
            old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I64(1)]))),
        });
        dest.write([begin(25), update, commit(100)]).await.unwrap();
        let (rows, evicted) =
            inserted(r.try_insert(w, vec![chunk_row(1), chunk_row(2), chunk_row(3)], 100, None));
        assert_eq!((rows, evicted), (1, 2));
        let last = capture.0.lock().unwrap().last().cloned().unwrap();
        assert_eq!(last.key, Row(vec![Value::Int(2)]));
    }

    #[tokio::test]
    async fn stream_schemas_track_the_last_decoded_schema() {
        let capture = Arc::new(Capture::default());
        let schemas = Arc::new(StreamSchemas::default());
        let dest =
            destination(&Registry::new(false), &capture).with_stream_schemas(schemas.clone());
        assert!(schemas.get("public", "users").is_none());
        let before = table(1, "users", &["id"]);
        let mut after = table(1, "users", &["id", "name"]);
        let mut inner = after.inner().clone();
        inner.snapshot_id = SnapshotId::new(PgLsn::from(50), PgLsn::from(49));
        after = ReplicatedTableSchema::all(Arc::new(inner));
        dest.write([insert(&before, 10)]).await.unwrap();
        let (schema, version) = schemas.get("public", "users").unwrap();
        assert_eq!((schema.column_schemas().count(), version), (1, 1));
        dest.write([insert(&before, 11), insert(&after, 60)])
            .await
            .unwrap();
        let (schema, version) = schemas.get("public", "users").unwrap();
        assert_eq!((schema.column_schemas().count(), version), (2, 2));
        assert!(schemas.get("public", "orders").is_none());
    }

    #[tokio::test]
    async fn recover_waits_for_chunk_emits_before_reset() {
        let (dest, emitter) = held(1);
        let (r, w) = windowed(emitter.clone());
        let dest = dest.with_reconciler(r.clone());
        let t = table(1, "t", &["id"]);
        let reply = submit(
            &dest,
            vec![begin(5), insert_key(&t, 9, 95), commit(100)],
            WriteEventsDurability::RequireDurable,
        )
        .await;
        emitter.release(0, Ok(()));
        assert_eq!(status(reply).await, DestinationWriteStatus::Durable);
        // The chunk's emit (1) stays in flight; the next stream batch (2) fails.
        let _ = inserted(r.try_insert(w, vec![chunk_row(1)], 100, None));
        assert_eq!(emitter.dispatched(), 2);
        let reply = submit(
            &dest,
            vec![begin(6), insert_key(&t, 8, 105), commit(110)],
            WriteEventsDurability::RequireDurable,
        )
        .await;
        emitter.release(2, Err(LogError::Backend("down".into())));
        tokio::time::timeout(Duration::from_secs(5), reply)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();

        // etl's replay: no reset (and nothing dispatched) until the chunk's emit resolved.
        let (tx, reply) = tokio::sync::oneshot::channel();
        let replay = tokio::spawn({
            let dest = dest.clone();
            async move {
                dest.submit(
                    vec![begin(6), insert_key(&t, 8, 105), commit(110)],
                    WriteEventsDurability::RequireDurable,
                    Box::new(move |result| {
                        let _ = tx.send(result);
                    }),
                )
                .await;
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(emitter.resets.load(Ordering::SeqCst), 0);
        assert_eq!(emitter.dispatched(), 3);
        emitter.release(1, Ok(()));
        tokio::time::timeout(Duration::from_secs(5), replay)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(emitter.resets.load(Ordering::SeqCst), 1);
        assert_eq!(emitter.dispatched(), 4);
        // Only the replayed commit counts after the recover.
        assert_eq!(r.frontier(), 110);
        emitter.release(3, Ok(()));
        assert_eq!(status(reply).await, DestinationWriteStatus::Durable);
    }

    #[tokio::test]
    async fn shutdown_waits_for_chunk_emits() {
        let (dest, emitter) = held(1);
        let (r, w) = windowed(emitter.clone());
        let dest = dest.with_reconciler(r.clone());
        dest.write_commit_only(100).await;
        let _ = inserted(r.try_insert(w, vec![chunk_row(1)], 100, None));
        let shutdown = tokio::spawn({
            let dest = dest.clone();
            async move { dest.shutdown_within(Duration::from_secs(5)).await }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            !shutdown.is_finished(),
            "shutdown did not wait for the chunk"
        );
        emitter.release(0, Ok(()));
        tokio::time::timeout(Duration::from_secs(5), shutdown)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    impl WalleDestination {
        /// Move the frontier with a commit-only batch.
        async fn write_commit_only(&self, end: u64) {
            let (tx, rx) = tokio::sync::oneshot::channel();
            self.submit(
                vec![commit(end)],
                WriteEventsDurability::RequireDurable,
                Box::new(move |result| {
                    let _ = tx.send(result);
                }),
            )
            .await;
            rx.await.unwrap().unwrap();
        }
    }
}
