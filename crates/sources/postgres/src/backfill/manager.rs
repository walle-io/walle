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
//! On pickup the table is validated (published, has a key: see [`super::key`]) and the backfill is
//! started with `pg_class.reltuples` as its estimate and the resolved key (its source and
//! columns), which the store records with the plan. Every chunk resolves the key again at its
//! snapshot; another key than the recorded one (its index was dropped, the primary key changed)
//! ends the chunk with [`KeyChanged`](ChunkError::KeyChanged). A backfill planned before key
//! strategies existed has no key columns recorded: its next chunk records the ones it resolved. Then, with up to `max_pending_chunks` chunks between
//! read and durable:
//!
//! 1. open a window ([`Reconciler::open`]) — before the chunk transaction starts;
//! 2. read the chunk ([`read_chunk`]) after the previous chunk's last key, or a follow-up chunk
//!    (see below);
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
//! # Follow-up chunks
//!
//! Under the default replica identity a partial update omits the key's unchanged TOAST columns.
//! When such an update, invisible in a chunk's snapshot, evicted the chunk's row of a key, the sink
//! would get the key's newer state without those columns. The reconciler reports these keys
//! (`refetch`), and the manager reads them again in a follow-up chunk, which re-reads exactly the
//! named keys (`(<key columns>) in (...)`, with the backfill's filter and the publication's row
//! filter). Only partial updates count: inserts, full updates and deletes already give the sink
//! the key's whole newer state, and a moved key's old key needs nothing, since the stream's update
//! carries the move.
//!
//! A follow-up chunk is a chunk like any other: it opens its own window before its transaction,
//! takes its own snapshot and insert LSN, and goes through `snapshot_taken` and `try_insert`. The
//! ordering argument never uses the shape of a chunk's `WHERE`, only that the chunk's rows are the
//! table's state at its snapshot for the keys it emits, so its rows are placed correctly too. It
//! takes part in the cursor rule like a keyset chunk: its `chunk_done` comes in chunk order, once
//! its emit and every earlier one are durable, and leaves the cursor alone (`cursor: None`).
//!
//! The keys to read again are persisted in the same `chunk_done` that moves the cursor past the
//! chunk that evicted them, with one attempt, so a crash between the two never forgets one.
//! Before a keyset read that starts after an earlier `chunk_done` persisted keys, the manager
//! reads up to the sizer's limit of persisted keys that no pending follow-up chunk is reading,
//! oldest first; a restart picks the set up from the store. A
//! follow-up chunk's `chunk_done` settles every key it asked for that it emitted, that the stream
//! superseded with a full change, that is absent (deleted, or no longer matching the filters), or
//! that reached [`FOLLOWUP_ATTEMPTS`]. A key it evicts again with a partial update is requeued
//! with one more attempt. An abandoned follow-up chunk, or one whose emit failed, is redone like
//! any chunk: its keys stay in the persisted set, with no attempt added. Giving up loses no
//! change, since every change of the key reaches the sink from the stream; it loses only the
//! backfill's full image, so the unchanged TOAST columns stay absent until the key's next full
//! image. Each give-up is counted and logged (the count, not the keys); `walle backfill status`
//! and the API (with `data:read`) show the last given-up keys. The backfill completes only once its
//! range is exhausted and its follow-up set is empty.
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
//! - A [`KeyChanged`](ChunkError::KeyChanged) is retried like a schema mismatch, then fails the
//!   backfill with the reason.
//! - A table that is not published, has no key, or a filter that fails fails the backfill with the
//!   reason.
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

use std::collections::{HashMap, HashSet, VecDeque};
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
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone, FollowUp, KeySource,
    RangeSpec, RangeState, StartPlan,
};
use walle_core::schema::{NewSchema, SchemaError, SchemaRegistry};
use walle_core::{Change, Op, Origin, Position, Row, SourceId};
use walle_telemetry::BackfillMetrics;

use super::chunk::{self, ChunkError, ChunkRead, ChunkRequest, ChunkScope, parse_lsn};
use super::key::{KeyRequest, check_identity_published, read_catalog_indexes, resolve_key};
use super::reconcile::{Abandon, ChunkRow, Insert, Reconciler, WindowId};
use super::sizing::ChunkSizer;
use super::snapshot::PgSnapshot;
use crate::convert::{cell_to_value, key_for, schema_columns};
use crate::destination::{IdleRecovery, StreamSchemas};

/// Most consecutive schema mismatches or decode errors of one table that are retried; the next
/// one fails it.
const SCHEMA_MISMATCH_RETRIES: u32 = 5;

/// Most consecutive source failures of one class (a SQLSTATE, e.g. `57014` for a statement
/// timeout) of one table; the last one fails the backfill. Connection failures do not count.
const SOURCE_FAILURE_LIMIT: u32 = 10;

/// How many times a key is read in all (the chunk that evicted it first included) before the
/// manager gives up re-reading it.
const FOLLOWUP_ATTEMPTS: u32 = 3;

/// A key as output text per key column (`keys_text`).
type KeyText = Vec<Option<String>>;

/// The longest backoff between redos.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// How the backfill manager paces itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillConfig {
    /// The most rows per chunk (the cap of the sizer).
    pub chunk_size: u32,
    /// The bytes a chunk aims at: the row limit follows the measured bytes per row, up to
    /// `chunk_size`, and a keyset chunk stops after the row that reaches it
    /// (`ChunkRequest::max_bytes`).
    pub chunk_bytes: u64,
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
            chunk_bytes: 8 * 1024 * 1024,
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

/// What [`SourceConn::probe`] found out about a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Probed {
    /// `pg_class.reltuples`; `None` when never analyzed.
    pub estimate: Option<u64>,
    pub key_source: KeySource,
    pub key_columns: Vec<String>,
}

/// One read-only source connection.
#[async_trait]
pub(crate) trait SourceConn: Send {
    /// `pg_current_snapshot()`.
    async fn snapshot(&mut self) -> Result<PgSnapshot, ChunkError>;

    /// Checks that the table exists, is published and has a key (`declared`, else its own; see
    /// [`resolve_key`]), and that the publication's column list keeps the columns its changes key
    /// by (see [`check_identity_published`]); returns its row estimate and key.
    async fn probe(
        &mut self,
        namespace: &str,
        table: &str,
        publication: &str,
        declared: Option<&[String]>,
    ) -> Result<Probed, ChunkError>;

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
        declared: Option<&[String]>,
    ) -> Result<Probed, ChunkError> {
        // `attnames` is NULL when the table is not published (else every published column).
        let row: Option<(i64, f64, Option<Vec<String>>)> = sqlx::query_as(
            "select c.oid::int8, c.reltuples::float8, \
               (select p.attnames::text[] from pg_catalog.pg_publication_tables p \
                where p.pubname::text = $1 and p.schemaname::text = $2 \
                  and p.tablename::text = $3) \
             from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where n.nspname::text = $2 and c.relname::text = $3",
        )
        .bind(publication)
        .bind(namespace)
        .bind(table)
        .fetch_optional(&mut self.0)
        .await?;
        let Some((oid, reltuples, Some(published))) = row else {
            return Err(ChunkError::NotPublished);
        };
        // Catalog reads only; every chunk resolves the key again at its own snapshot.
        let catalog = crate::seed::read_catalog_table(&mut self.0, oid).await?;
        let indexes = read_catalog_indexes(&mut self.0, oid).await?;
        let key = resolve_key(&catalog, &indexes, declared)?;
        check_identity_published(&catalog, &indexes, &key, &published)?;
        Ok(Probed {
            // -1 (Postgres 14+) or 0 before the first analyze.
            estimate: (reltuples >= 0.0).then_some(reltuples as u64),
            key_source: key.source,
            key_columns: key.names(),
        })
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

    /// `n` follow-up keys with `outcome` (`queued`, `emitted`, `absent`, `requeued`, `gave_up`).
    fn followups(&self, table: &str, outcome: &'static str, n: u64) {
        if n == 0 {
            return;
        }
        let [source, table] = self.table(table);
        self.metrics
            .followups
            .add(n, &[source, table, KeyValue::new("outcome", outcome)]);
    }

    /// The size of one chunk read: the received text of its replicated columns.
    fn chunk_bytes(&self, bytes: u64) {
        self.metrics
            .chunk_bytes
            .record(bytes as f64, std::slice::from_ref(&self.source));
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
    /// The keys a follow-up chunk asked for; `None` for a keyset chunk.
    followup: Option<Vec<FollowUp>>,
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
    Emitted(Durable),
    /// Its window is gone (closed by a stop or a redo): never dispatched.
    Closed,
    /// The emit failed; `recoveries` is the reconciler's count from before the dispatch.
    EmitFailed {
        recoveries: u64,
    },
}

/// A chunk whose emit is durable.
struct Durable {
    rows: u64,
    evicted: u64,
    /// The evicted keys to read again: an invisible partial update touched them.
    refetch: Vec<KeyText>,
}

impl Durable {
    fn empty() -> Self {
        Self {
            rows: 0,
            evicted: 0,
            refetch: Vec::new(),
        }
    }
}

/// What a chunk read.
enum ChunkKind {
    /// The next page of the keyset scan.
    Keyset {
        /// The keys of the chunk's last row; `None` for an empty chunk.
        last_key: Option<KeyText>,
        last: bool,
    },
    /// The keys of the range's follow-up set it asked for.
    FollowUp {
        asked: Vec<FollowUp>,
        /// How many of them the read did not return (deleted, or filtered out).
        absent: u64,
    },
}

/// A chunk between read and durable, in chunk order.
struct Pending {
    seq: u64,
    window: WindowId,
    kind: ChunkKind,
    /// `Some(Some(_))` once durable, `Some(None)` once lost.
    outcome: Option<Option<Durable>>,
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
        let probed = match conn
            .probe(&b.namespace, &b.table, &parts.publication, b.key.as_deref())
            .await
        {
            Ok(probed) => probed,
            Err(e @ (ChunkError::NotPublished | ChunkError::NoKey(_))) => {
                parts.recorder.chunk(&b.table, "failed", None);
                return Err(fail(parts, &b.id, &e.to_string()).await);
            }
            Err(e) => {
                tracing::warn!(backfill = %b.id, error = %e, "backfill validation failed; retrying");
                return Err(TableEnd::Retry);
            }
        };
        let estimate = probed.estimate;
        // One range over the whole table, in the key the table resolved to.
        let plan = StartPlan {
            key_source: probed.key_source,
            key_columns: probed.key_columns,
            ranges: vec![RangeSpec {
                no: 0,
                lo: None,
                hi: None,
            }],
            filenode: None,
        };
        let started = match parts.store.start(&b.id, estimate, plan).await {
            Ok(started) if started.state == BackfillState::Running => started,
            Ok(_) | Err(BackfillError::InvalidTransition { .. } | BackfillError::NotFound(_)) => {
                return Err(TableEnd::Stopped);
            }
            Err(e) => {
                tracing::warn!(backfill = %b.id, error = %e, "starting the backfill failed");
                return Err(TableEnd::Retry);
            }
        };
        if let Some(estimate) = estimate {
            parts.recorder.estimated(&b.table, estimate);
        }
        tracing::info!(backfill = %b.id, table = %format!("{}.{}", b.namespace, b.table), ?estimate, "backfill running");
        // The durable state of range 0 (the only one): a resume picks up its cursor and the keys
        // still to read again.
        let range = started
            .ranges
            .into_iter()
            .find(|r| r.spec.no == 0)
            .unwrap_or_else(|| {
                let mut range = RangeState::new(
                    RangeSpec {
                        no: 0,
                        lo: None,
                        hi: None,
                    },
                    None,
                );
                range.cursor = started.cursor;
                range
            });
        let cursor = range.cursor.clone();
        // The recorded key (the first writer's); a backfill planned before key strategies has no
        // columns recorded, and read in its primary key.
        let key_source = started.key_source.unwrap_or(KeySource::PrimaryKey);
        let key_columns = started.key_columns;
        let chunks = Chunks {
            key_source,
            key_columns,
            ctx: Arc::clone(&self.ctx),
            stop: self.stop.clone(),
            shutdown: self.shutdown.clone(),
            next_after: cursor.clone(),
            durable: cursor,
            backfill: self.backfill,
            exhausted: range.exhausted,
            range,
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
            sizer: ChunkSizer::new(parts.config.chunk_bytes, parts.config.chunk_size),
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
    /// Range 0 as last persisted: its follow-up set (the keys to read again, oldest first) and
    /// whether its scan is exhausted.
    range: RangeState,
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
    /// The key source the backfill recorded.
    key_source: KeySource,
    /// The key columns the backfill recorded; `None` until a chunk records them (a backfill
    /// planned before key strategies existed).
    key_columns: Option<Vec<String>>,
    /// Sizes the next read from the bytes per row of the earlier ones; kept across redos.
    sizer: ChunkSizer,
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
                self.exhausted = self.range.exhausted;
                self.abort = CancellationToken::new();
            }
            if self.redo.is_none() && self.reading.is_none() && self.pending.len() < max_pending {
                // Follow-ups first, before the next keyset chunk.
                match self.next_followups() {
                    Some(followups) => self.start_read(Some(followups)),
                    None if !self.exhausted => self.start_read(None),
                    None => {}
                }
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

    /// Up to `sizer.limit()` keys of the persisted follow-up set, oldest first, that no pending
    /// follow-up chunk is reading; `None` when there are none.
    fn next_followups(&self) -> Option<Vec<FollowUp>> {
        if self.range.followups.is_empty() {
            return None;
        }
        let reading: HashSet<&KeyText> = self
            .pending
            .iter()
            .filter_map(|p| match &p.kind {
                ChunkKind::FollowUp { asked, .. } => Some(asked),
                ChunkKind::Keyset { .. } => None,
            })
            .flatten()
            .map(|f| &f.key)
            .collect();
        let batch: Vec<FollowUp> = self
            .range
            .followups
            .iter()
            .filter(|f| !reading.contains(&f.key))
            .take(self.sizer.limit() as usize)
            .cloned()
            .collect();
        (!batch.is_empty()).then_some(batch)
    }

    /// Starts reading the next keyset chunk, or with `followup` a follow-up chunk of those keys.
    fn start_read(&mut self, followup: Option<Vec<FollowUp>>) {
        let seq = self.next_seq;
        self.next_seq += 1;
        let ctx = Arc::clone(&self.ctx);
        let conn = self.conn.take();
        let after = self.next_after.clone();
        let namespace = self.backfill.namespace.clone();
        let table = self.backfill.table.clone();
        let filter = self.backfill.filter.clone();
        let declared = self.backfill.key.clone();
        let key_source = self.key_source;
        let key_columns = self.key_columns.clone();
        let limit = self.sizer.limit();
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
                                followup,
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
                let keys: Vec<KeyText> = followup.iter().flatten().map(|f| f.key.clone()).collect();
                let scope = match &followup {
                    Some(_) => ChunkScope::Keys(&keys),
                    None => ChunkScope::After(after.as_deref()),
                };
                let result = conn
                    .read_chunk(
                        ChunkRequest {
                            namespace: &namespace,
                            table: &table,
                            scope,
                            limit,
                            filter: filter.as_deref(),
                            publication: &parts.publication,
                            statement_timeout: parts.config.statement_timeout,
                            key: KeyRequest {
                                declared: declared.as_deref(),
                                expected: Some(key_source),
                                expected_columns: key_columns.as_deref(),
                            },
                            max_bytes: Some(parts.config.chunk_bytes),
                        },
                        stream.map(|(schema, _)| schema),
                        seeded,
                    )
                    .await;
                ReadDone {
                    seq,
                    followup,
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
        // Measured even when the chunk is abandoned below: its rows were just as wide.
        self.sizer.observe(
            u32::try_from(read.rows.len()).unwrap_or(u32::MAX),
            read.bytes,
        );
        parts.recorder.chunk_bytes(read.bytes);
        if self.key_columns.is_none()
            && let Some(end) = self.record_key(&read).await
        {
            return Some(end);
        }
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
        let kind = match done.followup {
            Some(asked) => {
                let returned: HashSet<&KeyText> = read.keys_text.iter().collect();
                let absent = asked.iter().filter(|f| !returned.contains(&f.key)).count() as u64;
                ChunkKind::FollowUp { asked, absent }
            }
            None => {
                let last_key = read.keys_text.last().cloned();
                self.exhausted = read.last;
                if let Some(key) = &last_key {
                    self.next_after = Some(key.clone());
                }
                ChunkKind::Keyset {
                    last_key,
                    last: read.last,
                }
            }
        };
        if read.rows.is_empty() {
            // Nothing to put in order: durable as soon as every earlier chunk is.
            parts.recorder.emitted(&table, 0, 0);
            self.pending.push_back(Pending {
                seq: done.seq,
                window: window.id,
                kind,
                outcome: Some(Some(Durable::empty())),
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
            kind,
            outcome: None,
        });
        self.inflight.push(
            insert(
                Arc::clone(&self.ctx),
                self.abort.clone(),
                done.seq,
                window,
                ChunkRows {
                    rows,
                    keys_text: read.keys_text,
                    insert_lsn: read.insert_lsn,
                },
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
            ChunkError::NotPublished | ChunkError::NoKey(_) | ChunkError::Filter(_) => {
                parts.recorder.chunk(table, "failed", None);
                self.drop_pending().await;
                Some(fail(parts, &self.backfill.id, &e.to_string()).await)
            }
            // Deterministic: the same snapshot of the catalog or the same row fails again, so
            // these are retried a few times (the stream may catch up), then fail the backfill.
            ChunkError::SchemaMismatch(_)
            | ChunkError::KeyChanged(_)
            | ChunkError::Source(sqlx::Error::Decode(_)) => {
                if matches!(e, ChunkError::SchemaMismatch(_)) {
                    parts
                        .recorder
                        .chunk(table, "abandoned", Some("schema_mismatch"));
                } else if matches!(e, ChunkError::KeyChanged(_)) {
                    parts
                        .recorder
                        .chunk(table, "abandoned", Some("key_changed"));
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

    /// Records the key a chunk resolved on a backfill that has none recorded (planned before key
    /// strategies existed). A failed write is retried at the next chunk.
    async fn record_key(&mut self, read: &ChunkRead) -> Option<TableEnd> {
        let parts = &self.ctx.parts;
        if !parts.reconciler.holds_lease() {
            return None;
        }
        match parts
            .store
            .record_key(&self.backfill.id, read.key_source, read.key_columns.clone())
            .await
        {
            Ok(backfill) => {
                tracing::info!(backfill = %self.backfill.id, key_source = ?backfill.key_source, key_columns = ?backfill.key_columns, "backfill key recorded");
                self.key_source = backfill.key_source.unwrap_or(read.key_source);
                self.key_columns = backfill.key_columns;
                None
            }
            Err(BackfillError::InvalidTransition { .. } | BackfillError::NotFound(_)) => {
                self.drop_pending().await;
                Some(TableEnd::Stopped)
            }
            Err(e) => {
                tracing::warn!(backfill = %self.backfill.id, error = %e, "recording the backfill key failed; retrying at the next chunk");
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
            Inserted::Emitted(durable) => Some(durable),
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
        let lost = outcome.is_none();
        pending.outcome = Some(outcome);
        if lost && self.redo.is_none() {
            self.start_redo(None);
        }
    }

    /// Persists the cursor over every durable chunk at the head, in order. A lost chunk at the
    /// head drops it and everything after it.
    async fn advance(&mut self) -> Option<TableEnd> {
        while let Some(head) = self.pending.front() {
            match head.outcome {
                None => break,
                Some(None) => {
                    self.pending.clear();
                    break;
                }
                Some(Some(_)) => {}
            }
            let head = self.pending.pop_front().expect("checked above");
            let durable = head.outcome.flatten().expect("checked above");
            let (done, mut counts) = self.chunk_done(head.kind, durable);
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
                .chunk_done(&self.backfill.id, 0, done.clone())
                .await
            {
                Ok(mut backfill) => {
                    // The store's range 0 is the persisted follow-up set; one without ranges gets
                    // the same update applied here.
                    let gave_up_before = self.range.gave_up;
                    match backfill.ranges.iter().position(|r| r.spec.no == 0) {
                        Some(at) => self.range = backfill.ranges.swap_remove(at),
                        None => {
                            self.range.apply(&done);
                        }
                    }
                    // The store also gives up the requeued keys over its cap: count those as
                    // given up instead of queued or requeued.
                    let overflow = self
                        .range
                        .gave_up
                        .saturating_sub(gave_up_before)
                        .saturating_sub(done.gave_up);
                    if overflow > 0 {
                        counts.gave_up += overflow;
                        if counts.requeued >= overflow {
                            counts.requeued -= overflow;
                        } else {
                            counts.queued = counts.queued.saturating_sub(overflow);
                        }
                        tracing::warn!(
                            backfill = %self.backfill.id,
                            keys = overflow,
                            "gave up re-reading keys evicted by partial updates: too many are waiting to be read again; their unchanged TOAST columns stay absent until their next full image"
                        );
                    }
                    // The count only: keys are row data, shown by `walle backfill status` and the
                    // API (with `data:read`), not logged.
                    if done.gave_up > 0 {
                        tracing::warn!(
                            backfill = %self.backfill.id,
                            keys = done.gave_up,
                            attempts = FOLLOWUP_ATTEMPTS,
                            "gave up re-reading keys evicted by partial updates after every attempt; their unchanged TOAST columns stay absent until their next full image (walle backfill status lists the last 100 given-up keys)"
                        );
                    }
                    if let Some(cursor) = done.cursor {
                        self.durable = Some(cursor);
                    }
                    counts.record(&self.ctx.parts.recorder, &self.backfill.table);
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

    /// The `chunk_done` of a durable chunk, with its follow-up outcomes for the metrics.
    ///
    /// A keyset chunk queues its refetched keys with one attempt. A follow-up chunk settles every
    /// key it asked for except the ones it requeues: emitted (or superseded by a full change),
    /// absent, or given up at [`FOLLOWUP_ATTEMPTS`]. It leaves the cursor alone.
    fn chunk_done(&self, kind: ChunkKind, durable: Durable) -> (ChunkDone, FollowUpCounts) {
        let Durable {
            rows,
            evicted,
            refetch,
        } = durable;
        match kind {
            ChunkKind::Keyset { last_key, last } => {
                let cursor = last_key
                    .or_else(|| self.durable.clone())
                    .unwrap_or_default();
                let requeue: Vec<FollowUp> = refetch
                    .into_iter()
                    .map(|key| FollowUp { key, attempts: 1 })
                    .collect();
                let counts = FollowUpCounts {
                    queued: requeue.len() as u64,
                    ..FollowUpCounts::default()
                };
                let done = ChunkDone {
                    cursor: Some(cursor),
                    rows,
                    evicted,
                    last,
                    requeue,
                    settled: Vec::new(),
                    gave_up: 0,
                    gave_up_keys: Vec::new(),
                };
                (done, counts)
            }
            ChunkKind::FollowUp { asked, absent } => {
                let attempts: HashMap<&KeyText, u32> =
                    asked.iter().map(|f| (&f.key, f.attempts)).collect();
                let mut requeue = Vec::new();
                let mut gave_up_keys = Vec::new();
                for key in refetch {
                    let attempts = attempts.get(&key).copied().unwrap_or(0) + 1;
                    if attempts >= FOLLOWUP_ATTEMPTS {
                        // Logged once the chunk's `chunk_done` succeeded.
                        gave_up_keys.push(key);
                    } else {
                        requeue.push(FollowUp { key, attempts });
                    }
                }
                let gave_up = gave_up_keys.len() as u64;
                let requeued: HashSet<&KeyText> = requeue.iter().map(|f| &f.key).collect();
                let settled: Vec<KeyText> = asked
                    .iter()
                    .filter(|f| !requeued.contains(&f.key))
                    .map(|f| f.key.clone())
                    .collect();
                let counts = FollowUpCounts {
                    queued: 0,
                    emitted: (asked.len() as u64)
                        .saturating_sub(absent + requeue.len() as u64 + gave_up),
                    absent,
                    requeued: requeue.len() as u64,
                    gave_up,
                };
                let done = ChunkDone {
                    cursor: None,
                    rows,
                    evicted,
                    last: false,
                    requeue,
                    settled,
                    gave_up,
                    gave_up_keys,
                };
                (done, counts)
            }
        }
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

/// A read chunk's rows, to insert.
struct ChunkRows {
    rows: Vec<ChunkRow>,
    /// The key texts of `rows`, in the same order.
    keys_text: Vec<KeyText>,
    insert_lsn: u64,
}

/// Follow-up key outcomes of one durable chunk.
#[derive(Default)]
struct FollowUpCounts {
    queued: u64,
    emitted: u64,
    absent: u64,
    requeued: u64,
    gave_up: u64,
}

impl FollowUpCounts {
    fn record(&self, recorder: &BackfillRecorder, table: &str) {
        recorder.followups(table, "queued", self.queued);
        recorder.followups(table, "emitted", self.emitted);
        recorder.followups(table, "absent", self.absent);
        recorder.followups(table, "requeued", self.requeued);
        recorder.followups(table, "gave_up", self.gave_up);
    }
}

/// Inserts one chunk: [`Reconciler::try_insert`] until dispatched, then awaits its emit.
async fn insert(
    ctx: Arc<Ctx>,
    abort: CancellationToken,
    seq: u64,
    window: WindowGuard,
    chunk: ChunkRows,
    table: String,
) -> (u64, Inserted) {
    let ChunkRows {
        mut rows,
        keys_text,
        insert_lsn,
    } = chunk;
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
                refetch,
            } => {
                parts.recorder.phase("wait", waiting.elapsed());
                let emitting = Instant::now();
                let result = emit.await;
                parts.recorder.phase("emit", emitting.elapsed());
                return match result {
                    Ok(()) => {
                        parts.recorder.emitted(&table, rows, evicted);
                        let mut keys_text = keys_text;
                        let refetch = refetch
                            .into_iter()
                            .map(|i| std::mem::take(&mut keys_text[i]))
                            .collect();
                        (
                            seq,
                            Inserted::Emitted(Durable {
                                rows,
                                evicted,
                                refetch,
                            }),
                        )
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
