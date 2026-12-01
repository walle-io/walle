//! The backfill manager: runs inside the reader process of its source, picks up the source's
//! backfills from the [`BackfillStore`], reads each table in chunks and puts every chunk into the
//! reader's dispatch order through the [`Reconciler`].
//!
//! # Scheduling
//!
//! Every [`BackfillConfig::poll_interval`] the manager lists the source's `Pending` and `Running`
//! backfills and keeps up to `max_tables` of them running, each in its own task, once the run's
//! first seed published its schemas ([`SeededSchemas`]) and the apply slot exists with a
//! `confirmed_flush_lsn` (a snapshot from before the slot's consistent point could miss a
//! transaction that is neither in it nor streamed). Before the first
//! table starts it calls [`Reconciler::activate`], takes a snapshot on a source connection and
//! hands it to [`Reconciler::set_floor`]; once no table runs it calls
//! [`Reconciler::deactivate`]. A backfill that left the list (cancelled, or failed by someone
//! else) is stopped at that poll: its undispatched chunks are closed and nothing more of it is
//! dispatched. While active, the manager also polls the slot's `confirmed_flush_lsn` every
//! `frontier_poll`; it is the second half of the insertion rule's frontier.
//!
//! # One table
//!
//! On pickup the table is validated (published, has a primary key) and the backfill is started
//! with `pg_class.reltuples` as its estimate. Then, with up to `max_pending_chunks` chunks between
//! read and durable:
//!
//! 1. open a window ([`Reconciler::open`]) — before the chunk transaction starts;
//! 2. read the chunk ([`read_chunk`]) after the previous chunk's last key;
//! 3. hand its snapshot to [`Reconciler::snapshot_taken`];
//! 4. convert the rows to [`Op::Read`] changes ([`Origin::Backfill`], the stream's schema version);
//! 5. [`Reconciler::try_insert`] until dispatched, waking on [`Reconciler::advanced`] (created
//!    before each attempt, so no commit is missed) or on a new slot frontier;
//! 6. await the chunk's emit.
//!
//! Chunk n + 1 is read as soon as chunk n's read returned. Reads are rate limited by a token
//! bucket charged on rows read (`max_rows_per_second`, shared by the source's tables).
//!
//! # The cursor
//!
//! [`BackfillStore::chunk_done`] is called in chunk order, and for a chunk only once its emit and
//! every earlier chunk's emit are `Ok`. So the persisted cursor always lies over a durable prefix
//! and a restart (of the process or the backfill) never skips a row.
//!
//! # Failures
//!
//! - An abandoned chunk ([`Abandon`]: lingering commit, history gap), a source error, or a
//!   [`SchemaMismatch`](ChunkError::SchemaMismatch) (at most five in a row; the sixth fails the
//!   backfill) redoes the table from its durable cursor after a backoff (`retry_backoff`, doubling
//!   to 30 s, reset by every durable chunk). Every later pending chunk is dropped first: its window
//!   is closed if it was not dispatched, and its emit is awaited if it was. A redo is a new chunk
//!   with a new snapshot and new positions, never a re-dispatch.
//! - A failed emit redoes the same way, once the destination has recovered (the reconciler was
//!   resumed after the failure), since until then the emitter is poisoned. The destination
//!   recovers at its next stream write; when none came about one backoff later (an idle stream),
//!   the manager asks for an [`IdleRecovery`], which recovers only while every stream write
//!   resolved `Ok`.
//! - A decode error of a chunk row is retried like a schema mismatch, then fails the backfill.
//! - A source failure is recorded as the backfill's error ([`BackfillStore::note_error`], shown by
//!   `walle backfill status` until the next durable chunk) and redone. The tenth in a row of one
//!   class (a SQLSTATE, e.g. a statement timeout) fails the backfill; the connection failing (the
//!   source unreachable) never does.
//! - A table that is not published, has no primary key, or a filter that fails fails the
//!   backfill with the reason.
//! - Distributed mode: once the reader's lease is gone ([`Reconciler::holds_lease`]) a table task
//!   records neither a cursor nor a failure and ends; the new leader owns the backfill. A failure
//!   is also fenced in the store ([`BackfillStore::fail`] with `backfill:<source>` at the
//!   reader's epoch), so a stale leader can never fail a backfill a newer leader runs. The cursor
//!   is guarded by the check alone, which runs right before the write: only a write stalled past
//!   the guard's safety margin can land after a takeover, a cursor behind the new leader's, which
//!   re-copies rows (never skips one).
//!
//! The manager never holds the reconciler's lock across an `.await` (every reconciler call is
//! synchronous) and never waits for the stream: stream dispatch only ever takes that lock.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use etl::config::PgConnectionConfig;
use etl::data::Cell;
use etl::schema::{ReplicatedTableSchema, TableSchema};
use futures::FutureExt as _;
use futures::StreamExt as _;
use futures::future::{BoxFuture, OptionFuture};
use futures::stream::FuturesUnordered;
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider as _;
use sqlx::PgConnection;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use walle_core::backfill::{Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone};
use walle_core::schema::{NewSchema, SchemaError, SchemaRegistry};
use walle_core::{Change, Op, Origin, Position, Row, SourceId};
use walle_telemetry::BackfillMetrics;

use super::chunk::{self, ChunkError, ChunkRead, ChunkRequest, parse_lsn};
use super::reconcile::{Abandon, ChunkRow, Insert, Reconciler, WindowId};
use super::snapshot::PgSnapshot;
use crate::convert::{cell_to_value, key_for, schema_columns};
use crate::destination::{IdleRecovery, StreamSchemas};

/// Most consecutive schema mismatches or decode errors of one table that are retried; the next
/// one fails it.
const SCHEMA_MISMATCH_RETRIES: u32 = 5;

/// Most consecutive source failures of one class (a SQLSTATE, e.g. `57014` for a statement
/// timeout) of one table; the last one fails the backfill. Connection failures do not count.
const SOURCE_FAILURE_LIMIT: u32 = 10;

/// The longest backoff between redos.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// How the backfill manager paces itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillConfig {
    /// Rows per chunk.
    pub chunk_size: u32,
    /// Backfills (tables) running at once in this reader.
    pub max_tables: u32,
    /// Chunks of one table between read and durable.
    pub max_pending_chunks: u32,
    /// Rows read per second across the source's tables; `None` is unlimited.
    pub max_rows_per_second: Option<u32>,
    /// How often new backfills and cancels are picked up.
    pub poll_interval: Duration,
    /// How often the slot's `confirmed_flush_lsn` is read while a backfill runs.
    pub frontier_poll: Duration,
    /// The first backoff before a chunk is redone; it doubles up to 30 s.
    pub retry_backoff: Duration,
    /// The chunk query's `statement_timeout` (`SET LOCAL` in the chunk transaction); zero is no
    /// limit.
    pub statement_timeout: Duration,
}

impl Default for BackfillConfig {
    fn default() -> Self {
        Self {
            chunk_size: 5_000,
            max_tables: 2,
            max_pending_chunks: 2,
            max_rows_per_second: None,
            poll_interval: Duration::from_secs(1),
            frontier_poll: Duration::from_millis(250),
            retry_backoff: Duration::from_secs(1),
            statement_timeout: Duration::from_secs(300),
        }
    }
}

/// The schema each published table was last seeded with (etl's stored schema): what a chunk is
/// decoded with when the stream has not shown the table since the process started. Replaced on
/// every (re-)seed of the run's pipelines.
#[derive(Default)]
pub(crate) struct SeededSchemas {
    by_table: Mutex<HashMap<(String, String), Arc<TableSchema>>>,
    /// The run's first seed published its schemas: until then no table starts, so no chunk is
    /// decoded with a catalog-derived schema where the seeded one (e.g. a text fallback) differs.
    ready: std::sync::atomic::AtomicBool,
}

impl SeededSchemas {
    pub fn replace(&self, schemas: &[TableSchema]) {
        let by_table = schemas
            .iter()
            .map(|s| {
                (
                    (s.name.schema.clone(), s.name.name.clone()),
                    Arc::new(s.clone()),
                )
            })
            .collect();
        *self.by_table.lock().unwrap_or_else(PoisonError::into_inner) = by_table;
        self.ready.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn get(&self, namespace: &str, table: &str) -> Option<Arc<TableSchema>> {
        self.by_table
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(namespace.to_owned(), table.to_owned()))
            .cloned()
    }
}

/// Opens connections to the source database. A trait so the manager's tests run without one.
#[async_trait]
pub(crate) trait SourceDb: Send + Sync {
    async fn connect(&self) -> Result<Box<dyn SourceConn>, ChunkError>;
}

/// One read-only source connection.
#[async_trait]
pub(crate) trait SourceConn: Send {
    /// `pg_current_snapshot()`.
    async fn snapshot(&mut self) -> Result<PgSnapshot, ChunkError>;

    /// Checks that the table exists, is published and has a primary key; returns its
    /// `pg_class.reltuples` (`None` when never analyzed).
    async fn probe(
        &mut self,
        namespace: &str,
        table: &str,
        publication: &str,
    ) -> Result<Option<u64>, ChunkError>;

    /// See [`chunk::read_chunk`].
    async fn read_chunk(
        &mut self,
        req: ChunkRequest<'_>,
        stream: Option<ReplicatedTableSchema>,
        seeded: Option<Arc<TableSchema>>,
    ) -> Result<ChunkRead, ChunkError>;

    /// The slot's `confirmed_flush_lsn`, `None` without the slot.
    async fn confirmed_flush(&mut self, slot: &str) -> Result<Option<u64>, ChunkError>;
}

/// The real source: connections opened like etl's replication connection.
pub(crate) struct PgSourceDb {
    pub config: PgConnectionConfig,
}

#[async_trait]
impl SourceDb for PgSourceDb {
    async fn connect(&self) -> Result<Box<dyn SourceConn>, ChunkError> {
        let conn = chunk::connect_source(&self.config).await?;
        Ok(Box::new(PgSourceConn(conn)))
    }
}

struct PgSourceConn(PgConnection);

#[async_trait]
impl SourceConn for PgSourceConn {
    async fn snapshot(&mut self) -> Result<PgSnapshot, ChunkError> {
        let text: String = sqlx::query_scalar("select pg_catalog.pg_current_snapshot()::text")
            .fetch_one(&mut self.0)
            .await?;
        PgSnapshot::parse(&text)
            .map_err(|e| ChunkError::Source(sqlx::Error::Protocol(e.to_string())))
    }

    async fn probe(
        &mut self,
        namespace: &str,
        table: &str,
        publication: &str,
    ) -> Result<Option<u64>, ChunkError> {
        let row: Option<(f64, bool, bool)> = sqlx::query_as(
            "select c.reltuples::float8, \
               exists (select 1 from pg_catalog.pg_publication_tables p \
                       where p.pubname::text = $1 and p.schemaname::text = $2 \
                         and p.tablename::text = $3), \
               exists (select 1 from pg_catalog.pg_index i \
                       where i.indrelid = c.oid and i.indisprimary) \
             from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where n.nspname::text = $2 and c.relname::text = $3",
        )
        .bind(publication)
        .bind(namespace)
        .bind(table)
        .fetch_optional(&mut self.0)
        .await?;
        match row {
            None | Some((_, false, _)) => Err(ChunkError::NotPublished),
            Some((_, true, false)) => Err(ChunkError::NoPrimaryKey),
            // -1 (Postgres 14+) or 0 before the first analyze.
            Some((reltuples, true, true)) => Ok((reltuples >= 0.0).then_some(reltuples as u64)),
        }
    }

    async fn read_chunk(
        &mut self,
        req: ChunkRequest<'_>,
        stream: Option<ReplicatedTableSchema>,
        seeded: Option<Arc<TableSchema>>,
    ) -> Result<ChunkRead, ChunkError> {
        chunk::read_chunk(&mut self.0, req, stream, seeded).await
    }

    async fn confirmed_flush(&mut self, slot: &str) -> Result<Option<u64>, ChunkError> {
        let text: Option<Option<String>> = sqlx::query_scalar(
            "select confirmed_flush_lsn::text from pg_catalog.pg_replication_slots \
             where slot_name = $1 and database = pg_catalog.current_database()",
        )
        .bind(slot)
        .fetch_optional(&mut self.0)
        .await?;
        Ok(text.flatten().map(|t| parse_lsn(&t)).transpose()?)
    }
}

/// Records [`BackfillMetrics`]; the `source` attribute is built once.
#[derive(Clone)]
pub(crate) struct BackfillRecorder {
    metrics: BackfillMetrics,
    source: KeyValue,
}

impl BackfillRecorder {
    pub fn new(metrics: BackfillMetrics, source: &SourceId) -> Self {
        Self {
            metrics,
            source: KeyValue::new("source", source.to_string()),
        }
    }

    pub fn noop(source: &SourceId) -> Self {
        let meter = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
        Self::new(BackfillMetrics::new(&meter), source)
    }

    fn table(&self, table: &str) -> [KeyValue; 2] {
        [
            self.source.clone(),
            KeyValue::new("table", table.to_owned()),
        ]
    }

    fn emitted(&self, table: &str, rows: u64, evicted: u64) {
        let attributes = self.table(table);
        self.metrics.rows.add(rows, &attributes);
        self.metrics.evicted.add(evicted, &attributes);
        self.chunk(table, "emitted", None);
    }

    /// One chunk outcome: `emitted`, `abandoned` (with its `reason`) or `failed`.
    fn chunk(&self, table: &str, outcome: &'static str, reason: Option<&'static str>) {
        let [source, table] = self.table(table);
        let outcome = KeyValue::new("outcome", outcome);
        match reason {
            Some(reason) => self.metrics.chunks.add(
                1,
                &[source, table, outcome, KeyValue::new("reason", reason)],
            ),
            None => self.metrics.chunks.add(1, &[source, table, outcome]),
        }
    }

    fn phase(&self, phase: &'static str, elapsed: Duration) {
        self.metrics.chunk_duration.record(
            elapsed.as_secs_f64(),
            &[self.source.clone(), KeyValue::new("phase", phase)],
        );
    }

    fn active(&self, running: usize) {
        self.metrics.active.record(
            i64::try_from(running).unwrap_or(i64::MAX),
            std::slice::from_ref(&self.source),
        );
    }

    fn estimated(&self, table: &str, rows: u64) {
        self.metrics
            .estimated_rows
            .record(i64::try_from(rows).unwrap_or(i64::MAX), &self.table(table));
    }
}

/// Everything the manager needs from its reader.
pub(crate) struct ManagerParts {
    pub source_id: SourceId,
    pub publication: String,
    /// The apply slot, whose `confirmed_flush_lsn` is the polled frontier.
    pub slot: String,
    pub store: Arc<dyn BackfillStore>,
    pub db: Arc<dyn SourceDb>,
    pub reconciler: Arc<Reconciler>,
    /// Resets the emitter after a failed chunk emit while the stream is idle.
    pub recovery: Arc<IdleRecovery>,
    pub stream_schemas: Arc<StreamSchemas>,
    pub seeded: Arc<SeededSchemas>,
    /// Where a chunk's column set is registered when the stream has not stamped it.
    pub registry: Arc<dyn SchemaRegistry>,
    pub config: BackfillConfig,
    pub recorder: BackfillRecorder,
}

/// Shared by the manager loop and its table tasks.
struct Ctx {
    parts: ManagerParts,
    /// The slot's last polled `confirmed_flush_lsn`; 0 until known.
    slot_frontier: watch::Sender<u64>,
    limiter: Option<Limiter>,
}

/// A token bucket of capacity zero: each read waits until the rows read before it are paid
/// for at `rate` rows per second.
struct Limiter {
    rate: f64,
    next: Mutex<Instant>,
}

impl Limiter {
    fn new(rate: u32) -> Self {
        Self {
            rate: f64::from(rate.max(1)),
            next: Mutex::new(Instant::now()),
        }
    }

    async fn ready(&self) {
        let at = *self.next.lock().unwrap_or_else(PoisonError::into_inner);
        tokio::time::sleep_until(at).await;
    }

    fn charge(&self, rows: usize) {
        let mut next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
        *next = (*next).max(Instant::now()) + Duration::from_secs_f64(rows as f64 / self.rate);
    }
}

/// The backoff before a redo: `base`, doubling up to [`MAX_BACKOFF`].
struct Backoff {
    base: Duration,
    next: Duration,
}

impl Backoff {
    fn new(base: Duration) -> Self {
        Self { base, next: base }
    }

    fn next(&mut self) -> Duration {
        let delay = self.next;
        self.next = (self.next * 2).min(MAX_BACKOFF.max(self.base));
        delay
    }

    fn reset(&mut self) {
        self.next = self.base;
    }
}

/// The backfill manager of one reader run.
pub(crate) struct Manager {
    ctx: Arc<Ctx>,
}

impl Manager {
    pub fn new(parts: ManagerParts) -> Self {
        let limiter = parts.config.max_rows_per_second.map(Limiter::new);
        Self {
            ctx: Arc::new(Ctx {
                parts,
                slot_frontier: watch::Sender::new(0),
                limiter,
            }),
        }
    }

    /// Runs until `shutdown` fires; then deactivates the reconciler.
    pub async fn run(self, shutdown: CancellationToken) {
        let mut sched = Scheduler {
            ctx: self.ctx,
            tasks: JoinSet::new(),
            running: HashMap::new(),
            ids: HashMap::new(),
            aux: None,
            active: false,
            shutdown,
        };
        sched.run().await;
    }
}

/// How one table task ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableEnd {
    Completed,
    Failed,
    /// Cancelled, or otherwise no longer running in the store.
    Stopped,
    /// The reader shuts down.
    Shutdown,
    /// A transient failure before the table started (connect, probe, store); the next poll
    /// picks the backfill up again.
    Retry,
}

struct Scheduler {
    ctx: Arc<Ctx>,
    tasks: JoinSet<TableEnd>,
    /// Per running backfill id, the token that stops its task.
    running: HashMap<String, CancellationToken>,
    ids: HashMap<tokio::task::Id, String>,
    /// For the floor snapshot and the slot frontier.
    aux: Option<Box<dyn SourceConn>>,
    active: bool,
    shutdown: CancellationToken,
}

impl Scheduler {
    async fn run(&mut self) {
        let config = &self.ctx.parts.config;
        let mut poll = tokio::time::interval(config.poll_interval);
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut frontier = tokio::time::interval(config.frontier_poll);
        frontier.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => break,
                Some(joined) = self.tasks.join_next_with_id(), if !self.tasks.is_empty() => {
                    let (task, end) = match joined {
                        Ok((task, end)) => (task, Some(end)),
                        Err(e) => (e.id(), None),
                    };
                    if let Some(id) = self.ids.remove(&task) {
                        self.running.remove(&id);
                        tracing::debug!(source = %self.ctx.parts.source_id, backfill = %id, ?end, "backfill task ended");
                    }
                    self.ctx.parts.recorder.active(self.running.len());
                    if self.running.is_empty() && self.active {
                        self.ctx.parts.reconciler.deactivate();
                        self.active = false;
                    }
                }
                _ = poll.tick() => self.schedule().await,
                _ = frontier.tick(), if self.active => self.poll_frontier().await,
            }
        }
        for token in self.running.values() {
            token.cancel();
        }
        while self.tasks.join_next().await.is_some() {}
        if self.active {
            self.ctx.parts.reconciler.deactivate();
        }
        self.ctx.parts.recorder.active(0);
    }

    async fn aux(&mut self) -> Result<&mut Box<dyn SourceConn>, ChunkError> {
        if self.aux.is_none() {
            self.aux = Some(self.ctx.parts.db.connect().await?);
        }
        Ok(self.aux.as_mut().expect("connected above"))
    }

    /// Starts recording history, with the floor from a snapshot taken after that. `Ok(false)`
    /// (nothing done) while the apply slot does not exist yet or has no `confirmed_flush_lsn`.
    ///
    /// On a source's first start etl creates the slot asynchronously, in its apply worker. A
    /// chunk snapshot taken before the slot's consistent point would miss a transaction that
    /// commits between the two: it is invisible to the snapshot, so not in the chunk, and before
    /// the consistent point, so never streamed. Once the slot has a confirmed position its
    /// consistent point is behind us, and every later snapshot is taken after it.
    async fn activate(&mut self) -> Result<bool, ChunkError> {
        let slot = self.ctx.parts.slot.clone();
        let confirmed = match self.aux().await {
            Ok(conn) => conn.confirmed_flush(&slot).await,
            Err(e) => Err(e),
        };
        match confirmed {
            Ok(Some(_)) => {}
            Ok(None) => return Ok(false),
            Err(e) => {
                self.aux = None;
                return Err(e);
            }
        }
        let reconciler = Arc::clone(&self.ctx.parts.reconciler);
        reconciler.activate();
        let snapshot = match self.aux().await {
            Ok(conn) => conn.snapshot().await,
            Err(e) => Err(e),
        };
        match snapshot {
            Ok(snapshot) => {
                reconciler.set_floor(&snapshot);
                self.active = true;
                self.poll_frontier().await;
                Ok(true)
            }
            Err(e) => {
                reconciler.deactivate();
                self.aux = None;
                Err(e)
            }
        }
    }

    async fn poll_frontier(&mut self) {
        let slot = self.ctx.parts.slot.clone();
        let read = match self.aux().await {
            Ok(conn) => conn.confirmed_flush(&slot).await,
            Err(e) => Err(e),
        };
        match read {
            Ok(Some(lsn)) => {
                self.ctx.slot_frontier.send_if_modified(|frontier| {
                    let moved = lsn > *frontier;
                    *frontier = (*frontier).max(lsn);
                    moved
                });
            }
            Ok(None) => {}
            Err(e) => {
                tracing::debug!(source = %self.ctx.parts.source_id, error = %e, "reading the slot frontier failed");
                self.aux = None;
            }
        }
    }

    async fn schedule(&mut self) {
        let parts = &self.ctx.parts;
        let listed = match parts
            .store
            .list(
                Some(&parts.source_id),
                &[BackfillState::Pending, BackfillState::Running],
            )
            .await
        {
            Ok(listed) => listed,
            Err(e) => {
                tracing::warn!(source = %parts.source_id, error = %e, "listing backfills failed");
                return;
            }
        };
        for (id, token) in &self.running {
            if !listed.iter().any(|b| &b.id == id) {
                token.cancel();
            }
        }
        if !parts.seeded.is_ready() {
            return;
        }
        let max_tables = parts.config.max_tables.max(1) as usize;
        for backfill in listed {
            if self.running.len() >= max_tables {
                break;
            }
            if self.running.contains_key(&backfill.id) {
                continue;
            }
            if !self.active {
                match self.activate().await {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::debug!(source = %self.ctx.parts.source_id, slot = %self.ctx.parts.slot, "backfills wait for the apply slot");
                        return;
                    }
                    Err(e) => {
                        tracing::warn!(source = %self.ctx.parts.source_id, error = %e, "activating backfills failed");
                        return;
                    }
                }
            }
            let stop = CancellationToken::new();
            let id = backfill.id.clone();
            let table = TableRun {
                ctx: Arc::clone(&self.ctx),
                backfill,
                stop: stop.clone(),
                shutdown: self.shutdown.clone(),
            };
            let handle = self.tasks.spawn(table.run());
            self.ids.insert(handle.id(), id.clone());
            self.running.insert(id, stop);
        }
        self.ctx.parts.recorder.active(self.running.len());
    }
}

/// Closes its window when dropped (a no-op once the chunk was dispatched or abandoned).
struct WindowGuard {
    reconciler: Arc<Reconciler>,
    id: WindowId,
}

impl Drop for WindowGuard {
    fn drop(&mut self) {
        self.reconciler.close(self.id);
    }
}

/// A chunk read, with what it was read with.
struct ReadDone {
    seq: u64,
    conn: Option<Box<dyn SourceConn>>,
    window: Option<WindowGuard>,
    /// The stream's registered version of the schema the chunk was read with, if it was the
    /// stream's.
    stream_version: Option<u32>,
    elapsed: Duration,
    result: Result<ChunkRead, ChunkError>,
}

/// How a dispatched-or-not chunk ended.
enum Inserted {
    Emitted {
        rows: u64,
        evicted: u64,
    },
    /// Its window is gone (closed by a stop or a redo): never dispatched.
    Closed,
    /// The emit failed; `recoveries` is the reconciler's count from before the dispatch.
    EmitFailed {
        recoveries: u64,
    },
}

/// A chunk between read and durable, in chunk order.
struct Pending {
    seq: u64,
    window: WindowId,
    /// The keys of the chunk's last row; `None` for an empty chunk.
    last_key: Option<Vec<Option<String>>>,
    last: bool,
    /// `Some(Some((rows, evicted)))` once durable, `Some(None)` once lost.
    outcome: Option<Option<(u64, u64)>>,
}

/// A redo of the table from its durable cursor, once nothing is in flight.
struct Redo {
    not_before: Instant,
    /// After a failed emit: when the manager stops waiting for the stream to trigger the
    /// destination's recover and asks for an [`IdleRecovery`] itself.
    recover_at: Instant,
    /// Wait until the reconciler's recoveries passed this count.
    after_recoveries: Option<u64>,
}

struct TableRun {
    ctx: Arc<Ctx>,
    backfill: Backfill,
    stop: CancellationToken,
    shutdown: CancellationToken,
}

impl TableRun {
    async fn run(self) -> TableEnd {
        let stop = self.stop.clone();
        let shutdown = self.shutdown.clone();
        tokio::select! {
            biased;
            () = shutdown.cancelled() => TableEnd::Shutdown,
            () = stop.cancelled() => TableEnd::Stopped,
            started = self.start() => match started {
                Ok((table, conn)) => table.run(conn).await,
                Err(end) => end,
            },
        }
    }

    /// Validates the table and starts the backfill.
    async fn start(self) -> Result<(Chunks, Box<dyn SourceConn>), TableEnd> {
        let parts = &self.ctx.parts;
        let b = &self.backfill;
        let mut conn = parts.db.connect().await.map_err(|e| {
            tracing::warn!(backfill = %b.id, error = %e, "backfill cannot connect to the source");
            TableEnd::Retry
        })?;
        let estimate = match conn.probe(&b.namespace, &b.table, &parts.publication).await {
            Ok(estimate) => estimate,
            Err(e @ (ChunkError::NotPublished | ChunkError::NoPrimaryKey)) => {
                parts.recorder.chunk(&b.table, "failed", None);
                return Err(fail(parts, &b.id, &e.to_string()).await);
            }
            Err(e) => {
                tracing::warn!(backfill = %b.id, error = %e, "backfill validation failed; retrying");
                return Err(TableEnd::Retry);
            }
        };
        match parts.store.start(&b.id, estimate).await {
            Ok(started) if started.state == BackfillState::Running => {}
            Ok(_) | Err(BackfillError::InvalidTransition { .. } | BackfillError::NotFound(_)) => {
                return Err(TableEnd::Stopped);
            }
            Err(e) => {
                tracing::warn!(backfill = %b.id, error = %e, "starting the backfill failed");
                return Err(TableEnd::Retry);
            }
        }
        if let Some(estimate) = estimate {
            parts.recorder.estimated(&b.table, estimate);
        }
        tracing::info!(backfill = %b.id, table = %format!("{}.{}", b.namespace, b.table), ?estimate, "backfill running");
        let cursor = b.cursor.clone();
        let chunks = Chunks {
            ctx: Arc::clone(&self.ctx),
            stop: self.stop.clone(),
            shutdown: self.shutdown.clone(),
            next_after: cursor.clone(),
            durable: cursor,
            backfill: self.backfill,
            exhausted: false,
            pending: VecDeque::new(),
            inflight: FuturesUnordered::new(),
            reading: None,
            conn: None,
            next_seq: 0,
            abort: CancellationToken::new(),
            redo: None,
            backoff: Backoff::new(parts.config.retry_backoff),
            mismatches: 0,
            failures: None,
            version: None,
        };
        Ok((chunks, conn))
    }
}

/// The class a source failure counts in toward [`SOURCE_FAILURE_LIMIT`]: the SQLSTATE of a server
/// error, the kind of any other failure of the query. `None` for the connection failing (the
/// source unreachable or restarting), which never fails a backfill: the reader waits it out too.
fn failure_class(e: &sqlx::Error) -> Option<String> {
    match e {
        sqlx::Error::Database(db) => Some(
            db.code()
                .map_or_else(|| "database".to_owned(), |code| code.into_owned()),
        ),
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => None,
        sqlx::Error::Protocol(_) => Some("protocol".to_owned()),
        other => Some(
            format!("{other:?}")
                .chars()
                .take_while(|c| c.is_alphanumeric())
                .collect(),
        ),
    }
}

async fn fail(parts: &ManagerParts, id: &str, reason: &str) -> TableEnd {
    if !parts.reconciler.holds_lease() {
        // A stale leader (distributed mode) must not end a backfill the new leader runs.
        tracing::warn!(backfill = %id, reason, "backfill failure not recorded: the reader lost its lease");
        return TableEnd::Shutdown;
    }
    tracing::warn!(backfill = %id, reason, "backfill failed");
    // Distributed mode: fenced in the store too, so a stale leader that passed the check above
    // and stalled cannot fail it after a newer leader fenced `backfill:<source>`.
    let fence = parts.reconciler.backfill_fence();
    match parts.store.fail(id, reason, fence.as_ref()).await {
        Ok(_) => TableEnd::Failed,
        Err(e @ BackfillError::Fenced { .. }) => {
            tracing::warn!(backfill = %id, error = %e, "backfill failure not recorded: a newer reader leads the source");
            TableEnd::Shutdown
        }
        Err(BackfillError::InvalidTransition { .. } | BackfillError::NotFound(_)) => {
            TableEnd::Stopped
        }
        Err(e) => {
            tracing::warn!(backfill = %id, error = %e, "recording the backfill failure failed");
            TableEnd::Retry
        }
    }
}

type InsertFuture = BoxFuture<'static, (u64, Inserted)>;

/// The chunk pipeline of one running table.
struct Chunks {
    ctx: Arc<Ctx>,
    backfill: Backfill,
    stop: CancellationToken,
    shutdown: CancellationToken,
    /// The persisted cursor: every row up to it is durable.
    durable: Option<Vec<Option<String>>>,
    /// Where the next read starts.
    next_after: Option<Vec<Option<String>>>,
    /// A read returned the table's last chunk.
    exhausted: bool,
    pending: VecDeque<Pending>,
    inflight: FuturesUnordered<InsertFuture>,
    reading: Option<BoxFuture<'static, ReadDone>>,
    conn: Option<Box<dyn SourceConn>>,
    next_seq: u64,
    /// Cancelled to stop every undispatched insert of the current attempt.
    abort: CancellationToken,
    redo: Option<Redo>,
    backoff: Backoff,
    mismatches: u32,
    /// The class of the last source failures in a row and how many there were; reset by a
    /// successful read.
    failures: Option<(String, u32)>,
    /// The last resolved (column set, schema version) of a chunk not read with the stream's
    /// schema.
    version: Option<(Vec<walle_core::schema::Column>, u32)>,
}

impl Chunks {
    async fn run(mut self, conn: Box<dyn SourceConn>) -> TableEnd {
        self.conn = Some(conn);
        let reconciler = Arc::clone(&self.ctx.parts.reconciler);
        let frontier_poll = self.ctx.parts.config.frontier_poll;
        let max_pending = self.ctx.parts.config.max_pending_chunks.max(1) as usize;
        let recovery = Arc::clone(&self.ctx.parts.recovery);
        let retry_backoff = self.ctx.parts.config.retry_backoff;
        loop {
            // A failed emit poisoned the emitter. The destination recovers at its next write; on
            // an idle stream there is none, so after about one more backoff ask for an idle
            // recover (refused while a stream write is unresolved: then that write recovers).
            if let Some(redo) = &mut self.redo
                && let Some(seen) = redo.after_recoveries
                && self.inflight.is_empty()
                && self.reading.is_none()
                && Instant::now() >= redo.recover_at
                && reconciler.recoveries() <= seen
                && !recovery.recover(seen).await
            {
                redo.recover_at = Instant::now() + retry_backoff;
            }
            if let Some(redo) = &self.redo
                && self.inflight.is_empty()
                && self.reading.is_none()
                && Instant::now() >= redo.not_before
                && redo
                    .after_recoveries
                    .is_none_or(|seen| reconciler.recoveries() > seen)
            {
                self.redo = None;
                self.pending.clear();
                self.next_after = self.durable.clone();
                self.exhausted = false;
                self.abort = CancellationToken::new();
            }
            if self.redo.is_none()
                && self.reading.is_none()
                && !self.exhausted
                && self.pending.len() < max_pending
            {
                self.start_read();
            }
            // A redo waits for nothing in flight (those branches wake it), the backoff, and after a
            // failed emit the destination's recover, which it polls for.
            let redo_wake = self
                .redo
                .as_ref()
                .filter(|_| self.inflight.is_empty() && self.reading.is_none())
                .map(|redo| {
                    let at = match redo.after_recoveries {
                        Some(_) => redo.not_before.max(Instant::now() + frontier_poll),
                        None => redo.not_before,
                    };
                    tokio::time::sleep_until(at)
                });
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => return TableEnd::Shutdown,
                () = self.stop.cancelled() => {
                    self.drop_pending().await;
                    return TableEnd::Stopped;
                }
                Some((seq, inserted)) = self.inflight.next(), if !self.inflight.is_empty() => {
                    self.inserted(seq, inserted);
                    if let Some(end) = self.advance().await {
                        return end;
                    }
                }
                Some(done) = OptionFuture::from(self.reading.as_mut()), if self.reading.is_some() => {
                    self.reading = None;
                    if let Some(end) = self.read_done(done).await {
                        return end;
                    }
                }
                Some(()) = OptionFuture::from(redo_wake) => {}
            }
        }
    }

    fn start_read(&mut self) {
        let seq = self.next_seq;
        self.next_seq += 1;
        let ctx = Arc::clone(&self.ctx);
        let conn = self.conn.take();
        let after = self.next_after.clone();
        let namespace = self.backfill.namespace.clone();
        let table = self.backfill.table.clone();
        let filter = self.backfill.filter.clone();
        self.reading = Some(
            async move {
                let parts = &ctx.parts;
                if let Some(limiter) = &ctx.limiter {
                    limiter.ready().await;
                }
                let started = Instant::now();
                let mut conn = match conn {
                    Some(conn) => conn,
                    None => match parts.db.connect().await {
                        Ok(conn) => conn,
                        Err(e) => {
                            return ReadDone {
                                seq,
                                conn: None,
                                window: None,
                                stream_version: None,
                                elapsed: started.elapsed(),
                                result: Err(e),
                            };
                        }
                    },
                };
                let stream = parts.stream_schemas.get(&namespace, &table);
                let stream_version = stream.as_ref().map(|(_, version)| *version);
                let seeded = parts.seeded.get(&namespace, &table);
                // Before the chunk transaction starts.
                let window = WindowGuard {
                    id: parts.reconciler.open(&namespace, &table),
                    reconciler: Arc::clone(&parts.reconciler),
                };
                let result = conn
                    .read_chunk(
                        ChunkRequest {
                            namespace: &namespace,
                            table: &table,
                            after: after.as_deref(),
                            limit: parts.config.chunk_size.max(1),
                            filter: filter.as_deref(),
                            publication: &parts.publication,
                            statement_timeout: parts.config.statement_timeout,
                        },
                        stream.map(|(schema, _)| schema),
                        seeded,
                    )
                    .await;
                ReadDone {
                    seq,
                    conn: Some(conn),
                    window: Some(window),
                    stream_version,
                    elapsed: started.elapsed(),
                    result,
                }
            }
            .boxed(),
        );
    }

    async fn read_done(&mut self, done: ReadDone) -> Option<TableEnd> {
        let ctx = Arc::clone(&self.ctx);
        let parts = &ctx.parts;
        let table = self.backfill.table.clone();
        parts.recorder.phase("select", done.elapsed);
        self.conn = done.conn;
        let read = match done.result {
            Ok(read) => read,
            Err(e) => {
                drop(done.window);
                return self.read_failed(e).await;
            }
        };
        self.failures = None;
        let window = done.window.expect("a read result has its window");
        if let Some(limiter) = &ctx.limiter {
            limiter.charge(read.rows.len());
        }
        if let Err(abandon) = parts.reconciler.snapshot_taken(window.id, &read.snapshot) {
            let reason = match abandon {
                Abandon::Lingering { .. } => "lingering",
                Abandon::HistoryGap { .. } => "history_gap",
            };
            tracing::debug!(backfill = %self.backfill.id, ?abandon, "chunk abandoned");
            parts.recorder.chunk(&table, "abandoned", Some(reason));
            self.start_redo(None);
            return None;
        }
        self.mismatches = 0;
        let last_key = read.keys_text.last().cloned();
        self.exhausted = read.last;
        if let Some(key) = &last_key {
            self.next_after = Some(key.clone());
        }
        if read.rows.is_empty() {
            // Nothing to put in order: durable as soon as every earlier chunk is.
            parts.recorder.emitted(&table, 0, 0);
            self.pending.push_back(Pending {
                seq: done.seq,
                window: window.id,
                last_key: None,
                last: read.last,
                outcome: Some(Some((0, 0))),
            });
            drop(window);
            return self.advance().await;
        }
        let version = match done.stream_version {
            Some(version) => version,
            None => match self.version(&read.schema, read.insert_lsn).await {
                Ok(version) => version,
                Err(e) => {
                    tracing::warn!(backfill = %self.backfill.id, error = %e, "registering the chunk schema failed");
                    self.ctx.parts.recorder.chunk(&table, "failed", None);
                    self.start_redo(None);
                    return None;
                }
            },
        };
        let rows = self.chunk_rows(&read.schema, version, read.rows);
        self.pending.push_back(Pending {
            seq: done.seq,
            window: window.id,
            last_key,
            last: read.last,
            outcome: None,
        });
        self.inflight.push(
            insert(
                Arc::clone(&self.ctx),
                self.abort.clone(),
                done.seq,
                window,
                rows,
                read.insert_lsn,
                table,
            )
            .boxed(),
        );
        None
    }

    async fn read_failed(&mut self, e: ChunkError) -> Option<TableEnd> {
        let ctx = Arc::clone(&self.ctx);
        let parts = &ctx.parts;
        let table = self.backfill.table.clone();
        let table = &table;
        match e {
            ChunkError::NotPublished | ChunkError::NoPrimaryKey | ChunkError::Filter(_) => {
                parts.recorder.chunk(table, "failed", None);
                self.drop_pending().await;
                Some(fail(parts, &self.backfill.id, &e.to_string()).await)
            }
            // Deterministic: the same snapshot of the catalog or the same row fails again, so
            // these are retried a few times (the stream may catch up), then fail the backfill.
            ChunkError::SchemaMismatch(_) | ChunkError::Source(sqlx::Error::Decode(_)) => {
                if matches!(e, ChunkError::SchemaMismatch(_)) {
                    parts
                        .recorder
                        .chunk(table, "abandoned", Some("schema_mismatch"));
                } else {
                    parts.recorder.chunk(table, "failed", None);
                    self.conn = None;
                }
                self.mismatches += 1;
                if self.mismatches > SCHEMA_MISMATCH_RETRIES {
                    self.drop_pending().await;
                    let reason = format!("{e} (after {SCHEMA_MISMATCH_RETRIES} retries)");
                    return Some(fail(parts, &self.backfill.id, &reason).await);
                }
                tracing::debug!(backfill = %self.backfill.id, error = %e, "chunk schema mismatch or decode error; retrying");
                self.start_redo(None);
                None
            }
            ChunkError::Source(source) => {
                parts.recorder.chunk(table, "failed", None);
                let message = format!("source query failed: {source}");
                tracing::warn!(backfill = %self.backfill.id, error = %message, "chunk read failed; retrying");
                // A failed or cancelled read may leave the connection mid-query.
                self.conn = None;
                if let Some(class) = failure_class(&source) {
                    let count = match &mut self.failures {
                        Some((last, count)) if *last == class => {
                            *count += 1;
                            *count
                        }
                        failures => {
                            *failures = Some((class, 1));
                            1
                        }
                    };
                    if count >= SOURCE_FAILURE_LIMIT {
                        self.drop_pending().await;
                        let reason = format!("{message} ({count} consecutive failures)");
                        return Some(fail(parts, &self.backfill.id, &reason).await);
                    }
                }
                // So `walle backfill status` shows why a running backfill makes no progress.
                match parts.store.note_error(&self.backfill.id, &message).await {
                    Ok(_) => {}
                    Err(BackfillError::InvalidTransition { .. } | BackfillError::NotFound(_)) => {
                        self.drop_pending().await;
                        return Some(TableEnd::Stopped);
                    }
                    Err(e) => {
                        tracing::warn!(backfill = %self.backfill.id, error = %e, "recording the chunk failure failed");
                    }
                }
                self.start_redo(None);
                None
            }
        }
    }

    /// The schema version of a chunk not read with the stream's schema: the registered version
    /// of its column set, or a new registration.
    async fn version(
        &mut self,
        schema: &ReplicatedTableSchema,
        insert_lsn: u64,
    ) -> Result<u32, SchemaError> {
        let columns = schema_columns(schema);
        if let Some((cached, version)) = &self.version
            && *cached == columns
        {
            return Ok(*version);
        }
        let parts = &self.ctx.parts;
        let b = &self.backfill;
        let known = parts
            .registry
            .history(&parts.source_id)
            .await?
            .into_iter()
            .find(|v| v.namespace == b.namespace && v.table == b.table && v.columns == columns)
            .map(|v| v.version);
        let version = match known {
            Some(version) => version,
            None => {
                // A stream position: the stream showed this column set by the chunk's insert LSN
                // at the latest (the catalog at its snapshot has it), so registering it there
                // never hides an older column set from a replay that resumes before it.
                let at_snapshot = Position::postgres(insert_lsn, 0);
                let first_position = parts
                    .reconciler
                    .last_stream_position()
                    .filter(|p| p.as_postgres().is_some())
                    .map_or(at_snapshot.clone(), |p| p.max(at_snapshot));
                parts
                    .registry
                    .register(NewSchema {
                        source_id: parts.source_id.clone(),
                        namespace: b.namespace.clone(),
                        table: b.table.clone(),
                        columns: columns.clone(),
                        first_position,
                    })
                    .await?
                    .version
            }
        };
        self.version = Some((columns, version));
        Ok(version)
    }

    fn chunk_rows(
        &self,
        schema: &ReplicatedTableSchema,
        version: u32,
        rows: Vec<Vec<Cell>>,
    ) -> Vec<ChunkRow> {
        let b = &self.backfill;
        rows.into_iter()
            .map(|cells| {
                let change = Change {
                    source_id: self.ctx.parts.source_id.clone(),
                    namespace: b.namespace.clone(),
                    table: b.table.clone(),
                    op: Op::Read,
                    key: key_for(schema, &cells),
                    before: None,
                    after: Some(Row(cells.iter().map(cell_to_value).collect())),
                    changed_cols: None,
                    schema_version: version,
                    // Assigned at dispatch.
                    position: Position::backfill(0, 0),
                    txn: None,
                    origin: Origin::Backfill {
                        backfill_id: b.id.clone(),
                        pipelines: b.pipelines.clone(),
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
            })
            .collect()
    }

    /// Records one insert's outcome; a lost chunk starts a redo.
    fn inserted(&mut self, seq: u64, inserted: Inserted) {
        let outcome = match inserted {
            Inserted::Emitted { rows, evicted } => Some((rows, evicted)),
            Inserted::Closed => None,
            Inserted::EmitFailed { recoveries } => {
                self.start_redo(Some(recoveries));
                None
            }
        };
        let Some(pending) = self.pending.iter_mut().find(|p| p.seq == seq) else {
            // Dropped by a redo already.
            return;
        };
        pending.outcome = Some(outcome);
        if outcome.is_none() && self.redo.is_none() {
            self.start_redo(None);
        }
    }

    /// Persists the cursor over every durable chunk at the head, in order. A lost chunk at the
    /// head drops it and everything after it.
    async fn advance(&mut self) -> Option<TableEnd> {
        while let Some(head) = self.pending.front() {
            let (rows, evicted) = match head.outcome {
                None => break,
                Some(None) => {
                    self.pending.clear();
                    break;
                }
                Some(Some(counts)) => counts,
            };
            let head = self.pending.pop_front().expect("checked above");
            let cursor = head
                .last_key
                .or_else(|| self.durable.clone())
                .unwrap_or_default();
            let done = ChunkDone {
                cursor: cursor.clone(),
                rows,
                evicted,
                last: head.last,
            };
            if !self.ctx.parts.reconciler.holds_lease() {
                // A stale leader (distributed mode): its emits were durable, but recording the
                // cursor now could move the new leader's cursor back under it (D6 audit).
                tracing::warn!(backfill = %self.backfill.id, "cursor not recorded: the reader lost its lease");
                self.drop_pending().await;
                return Some(TableEnd::Shutdown);
            }
            match self
                .ctx
                .parts
                .store
                .chunk_done(&self.backfill.id, done)
                .await
            {
                Ok(backfill) => {
                    self.durable = Some(cursor);
                    self.backoff.reset();
                    match backfill.state {
                        BackfillState::Completed => {
                            tracing::info!(backfill = %self.backfill.id, rows = backfill.rows, "backfill completed");
                            return Some(TableEnd::Completed);
                        }
                        state if state.is_terminal() => {
                            self.drop_pending().await;
                            return Some(TableEnd::Stopped);
                        }
                        _ => {}
                    }
                }
                Err(BackfillError::InvalidTransition { .. } | BackfillError::NotFound(_)) => {
                    self.drop_pending().await;
                    return Some(TableEnd::Stopped);
                }
                Err(e) => {
                    tracing::warn!(backfill = %self.backfill.id, error = %e, "persisting the cursor failed; redoing from the last one");
                    self.start_redo(None);
                    self.pending.clear();
                    break;
                }
            }
        }
        None
    }

    /// Drops every pending chunk and redoes the table from the durable cursor once nothing is in
    /// flight and the backoff (and, after a failed emit, the destination's recover) passed.
    fn start_redo(&mut self, after_recoveries: Option<u64>) {
        self.close_pending();
        match &mut self.redo {
            Some(redo) => {
                redo.after_recoveries = redo.after_recoveries.max(after_recoveries);
            }
            None => {
                let delay = self.backoff.next();
                let not_before = Instant::now() + delay;
                self.redo = Some(Redo {
                    not_before,
                    recover_at: not_before + delay,
                    after_recoveries,
                });
            }
        }
    }

    /// Closes the window of every pending chunk not yet dispatched, so none of them is.
    fn close_pending(&mut self) {
        self.abort.cancel();
        for pending in &self.pending {
            self.ctx.parts.reconciler.close(pending.window);
        }
        self.reading = None;
    }

    /// Stops for good: closes undispatched chunks and awaits the emits of dispatched ones.
    async fn drop_pending(&mut self) {
        self.close_pending();
        self.pending.clear();
        self.conn = None;
        while self.inflight.next().await.is_some() {}
    }
}

/// Inserts one chunk: [`Reconciler::try_insert`] until dispatched, then awaits its emit.
async fn insert(
    ctx: Arc<Ctx>,
    abort: CancellationToken,
    seq: u64,
    window: WindowGuard,
    mut rows: Vec<ChunkRow>,
    insert_lsn: u64,
    table: String,
) -> (u64, Inserted) {
    let parts = &ctx.parts;
    let reconciler = &parts.reconciler;
    let mut slot = ctx.slot_frontier.subscribe();
    let waiting = Instant::now();
    loop {
        if abort.is_cancelled() {
            return (seq, Inserted::Closed);
        }
        // Created before the attempt, so a commit dispatched between the attempt and the wait
        // still wakes it.
        let advanced = reconciler.advanced();
        tokio::pin!(advanced);
        let recoveries = reconciler.recoveries();
        let slot_frontier = Some(*slot.borrow_and_update()).filter(|&lsn| lsn > 0);
        match reconciler.try_insert(window.id, rows, insert_lsn, slot_frontier) {
            Insert::Dispatched {
                emit,
                rows,
                evicted,
            } => {
                parts.recorder.phase("wait", waiting.elapsed());
                let emitting = Instant::now();
                let result = emit.await;
                parts.recorder.phase("emit", emitting.elapsed());
                return match result {
                    Ok(()) => {
                        parts.recorder.emitted(&table, rows, evicted);
                        (seq, Inserted::Emitted { rows, evicted })
                    }
                    Err(e) => {
                        tracing::warn!(table = %table, error = %e, "backfill chunk emit failed; redoing it after the reader recovers");
                        parts.recorder.chunk(&table, "failed", None);
                        (seq, Inserted::EmitFailed { recoveries })
                    }
                };
            }
            Insert::NotYet(back) => rows = back,
            Insert::Closed(rows) => {
                tracing::debug!(table = %table, rows = rows.len(), "backfill chunk closed before dispatch");
                return (seq, Inserted::Closed);
            }
        }
        tokio::select! {
            biased;
            () = abort.cancelled() => return (seq, Inserted::Closed),
            () = &mut advanced => {}
            _ = slot.changed() => {}
            () = tokio::time::sleep(parts.config.frontier_poll) => {}
        }
    }
}

#[cfg(test)]
mod tests;
