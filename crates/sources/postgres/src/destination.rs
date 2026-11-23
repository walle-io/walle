//! The etl destination that appends replication events to walle's log.

use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex, PoisonError},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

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
use opentelemetry::{KeyValue, metrics::MeterProvider as _};
use walle_core::{
    Change, SourceId, Txn,
    emit::Emitter,
    log::LogError,
    schema::{Column, NewSchema, SchemaError, SchemaRegistry},
};

use tracing::Instrument as _;
use walle_telemetry::{SourceMetrics, trace::current_traceparent};

use crate::convert::{ChangeContext, event_to_changes, schema_columns, txn_from_begin};
use crate::union::TEXT_FALLBACK_FACT;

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
    source: [KeyValue; 1],
}

impl Recorder {
    pub(crate) fn new(metrics: SourceMetrics, source: &SourceId) -> Self {
        Self {
            metrics,
            source: [KeyValue::new("source", source.to_string())],
        }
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

    fn registration(&self, table: &str) {
        self.metrics.schema_registrations.add(
            1,
            &[
                self.source[0].clone(),
                KeyValue::new("table", table.to_owned()),
            ],
        );
    }

    /// A batch reached `write_events`: each change's age since the source commit. Recorded at
    /// receipt, so an etl retry of a failed batch records it again.
    fn received<'a>(&self, changes: impl IntoIterator<Item = &'a Change>) {
        let now_micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
        for txn in changes.into_iter().filter_map(|c| c.txn.as_ref()) {
            // Clock skew between the source and this host can make the difference negative.
            let micros = now_micros.saturating_sub(txn.commit_ts).max(0);
            self.metrics
                .receive_latency
                .record(micros as f64 / 1_000_000.0, &self.source);
        }
    }

    /// A batch of `changes` was emitted durably.
    fn emitted(&self, changes: usize) {
        self.metrics.changes.add(changes as u64, &self.source);
        self.metrics
            .batch_events
            .record(changes as f64, &self.source);
    }

    /// Convert, register and emit time of one batch, successful or not.
    fn finished(&self, started: Instant) {
        self.metrics
            .batch_duration
            .record(started.elapsed().as_secs_f64(), &self.source);
    }
}

/// Converts each streamed batch into changes, emits them, and reports the batch `Durable` only
/// after the emit returned `Ok`, so etl never advances its slot past changes the log lacks.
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
        }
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

    /// Convert `events` in order, tracking transaction boundaries. Returns the changes, each
    /// with the schema it was decoded with.
    fn convert<'a>(&self, events: &'a [Event]) -> Vec<(Change, &'a ReplicatedTableSchema)> {
        let mut open_txn = self.open_txn.lock().unwrap_or_else(PoisonError::into_inner);
        let mut changes = Vec::with_capacity(events.len());
        for event in events {
            match event {
                Event::Begin(begin) => *open_txn = Some(txn_from_begin(begin)),
                Event::Commit(_) => *open_txn = None,
                other => {
                    let ctx = ChangeContext {
                        source_id: self.source_id.clone(),
                        txn: open_txn.clone(),
                    };
                    changes.extend(event_to_changes(other, &ctx));
                }
            }
        }
        changes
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
        for idx in sightings {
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
        let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        for (table, idx) in last {
            current.insert(table, keys[idx].clone());
        }
        Ok(())
    }

    /// Convert, register schemas, emit; `Durable` only once the emit returned `Ok`. A batch with
    /// changes runs in span `walle.source.batch`; when that span is sampled, each change carries
    /// its `traceparent`.
    async fn write(&self, events: &[Event]) -> EtlResult<DestinationWriteStatus> {
        let started = Instant::now();
        let changes = self.convert(events);
        if changes.is_empty() {
            return Ok(DestinationWriteStatus::Durable);
        }
        let span = tracing::info_span!(
            "walle.source.batch",
            source = %self.source_id,
            events = changes.len()
        );
        self.write_changes(changes, started).instrument(span).await
    }

    async fn write_changes(
        &self,
        mut changes: Vec<(Change, &ReplicatedTableSchema)>,
        started: Instant,
    ) -> EtlResult<DestinationWriteStatus> {
        // One check per batch; an unsampled batch allocates nothing per change.
        if let Some(traceparent) = current_traceparent() {
            for (change, _) in &mut changes {
                change.trace = Some(traceparent.clone());
            }
        }
        self.recorder.received(changes.iter().map(|(c, _)| c));
        let count = changes.len();
        let result = match self.stamp_versions(&mut changes).await {
            Ok(()) => {
                let changes = changes.into_iter().map(|(c, _)| c).collect();
                self.emitter.emit(changes).await.map_err(emit_error)
            }
            Err(e) => Err(schema_error(e)),
        };
        if result.is_ok() {
            self.recorder.emitted(count);
        }
        self.recorder.finished(started);
        result.map(|()| DestinationWriteStatus::Durable)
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

fn emit_error(err: LogError) -> EtlError {
    // A backend failure is transient (etl retries); fencing and the rest need intervention.
    let kind = match err {
        LogError::Backend(_) => ErrorKind::DestinationConnectionFailed,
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
        _durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        // Every write is made durable before it is reported, so an empty `RequireDurable`
        // barrier has no outstanding work and completes immediately.
        let result = self.write(&events).await;
        async_result.send(result);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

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

    #[async_trait]
    impl Emitter for Capture {
        async fn emit(&self, batch: Vec<Change>) -> Result<(), LogError> {
            self.0.lock().unwrap().extend(batch);
            Ok(())
        }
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

        dest.write(&[insert(&users, 10), insert(&users, 11), insert(&orders, 12)])
            .await
            .unwrap();
        dest.write(&[insert(&users, 20), insert(&orders, 21)])
            .await
            .unwrap();
        // A truncate of a known table reuses its version too.
        dest.write(&[Event::Truncate(TruncateEvent {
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
        dest.write(&[insert(&users, 10), insert(&orders, 11)])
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

        dest.write(&[insert(&before, 10), insert(&after, 60)])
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

        dest.write(&[insert(&a, 10), insert(&a, 11), insert(&b, 20)])
            .await
            .unwrap();
        dest.write(&[insert(&b, 21), insert(&a, 30), insert(&a, 31)])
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
        dest.write(&events).await.unwrap();
        // Nothing to convert: not a batch.
        dest.write(&[]).await.unwrap();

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
        #[async_trait]
        impl Emitter for Failing {
            async fn emit(&self, _: Vec<Change>) -> Result<(), LogError> {
                Err(LogError::Backend("down".into()))
            }
        }
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let registry = Registry::new(false);
        let users = table(1, "users", &["id"]);
        let recorder =
            || Recorder::new(SourceMetrics::new(&metrics.meter()), &SourceId::from("src"));
        // First start registers; a second destination (re-seed) finds it registered.
        let first = destination(&registry, &Arc::new(Capture::default())).with_recorder(recorder());
        first.write(&[insert(&users, 10)]).await.unwrap();
        let again = WalleDestination::new(SourceId::from("src"), Arc::new(Failing), registry)
            .with_recorder(recorder());
        again.write(&[insert(&users, 11)]).await.unwrap_err();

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
        let _guard = tracing::subscriber::set_default(traces.subscriber());
        let registry = Registry::new(false);
        let capture = Arc::new(Capture::default());
        let dest = destination(&registry, &capture);
        let users = table(1, "users", &["id"]);
        dest.write(&[insert(&users, 10), insert(&users, 11)])
            .await
            .unwrap();
        dest.write(&[insert(&users, 20), insert(&users, 21)])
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
            .write(&[insert(&table(1, "users", &["id"]), 10)])
            .await
            .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DestinationConnectionFailed);
        assert!(capture.0.lock().unwrap().is_empty());
    }
}
