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
//! started with `pg_class.reltuples` as its estimate, the resolved key (its source and columns)
//! and its key ranges, which the store records as the plan (the first writer's plan wins). The
//! ranges come from the first key column's statistics ([`super::ranges`]): up to the backfill's
//! `parallelism` (else [`BackfillConfig::parallelism`]), at most one per
//! [`BackfillConfig::min_rows_per_range`] estimated rows. A table is read in one range by
//! default. Each range is read by its own [`RangeRun`], every keyset chunk bounded by its range's
//! predicate, to its end (its scan exhausted and its follow-ups settled); up to the same
//! parallelism of them run at once, the others start in range order as earlier ones settle.
//!
//! # Parallel ranges
//!
//! A `RangeRun` owns everything of its range: the cursor and `exhausted`, the sizer, the pending
//! chunks, the follow-up set and the keys its pending follow-up chunks read, the redo and its
//! backoff, the key check (and recording a migrated backfill's key) and the give-up log and
//! metric. So a redo of one range drops only that range's pending chunks, and each range's
//! `chunk_done` calls come in its own chunk order. Chunks of different ranges are disjoint in
//! keys, and each is placed by its own window and snapshot: the ordering argument holds per chunk
//! with no reference to other open chunks, so running ranges at once changes only memory (open
//! windows) and source load. The reconciler prunes its history below the lowest `xmin` of every
//! open window, so concurrent windows keep the history they need.
//!
//! A range that ends the table (completed, failed, stopped, the lease lost, shut down) stops every
//! other range of it: each closes its undispatched chunks, awaits its dispatched ones and writes
//! no cursor or failure. A failure from any range fails the backfill (fenced, see below).
//!
//! Chunk reads take a [`ReadPermit`] of the source's [`ReadPermits`]
//! ([`BackfillConfig::max_connections`], shared by every table and range of the source): held
//! from before the chunk transaction's `BEGIN` to its commit, and released before the chunk waits
//! for the frontier, so a waiting chunk holds no source connection. A connection whose read ended
//! cleanly is kept idle for the next read; one whose read failed or was dropped is closed. The
//! table probe uses a permit too, so the source's backfills use at most `max_connections`
//! connections plus the manager's own (floor snapshot and slot frontier).
//!
//! # Throttling
//!
//! While backfills run and [`ThrottleConfig::enabled`], the scheduler reads the throttle's
//! signals every [`ThrottleConfig::interval`] (one query on its own source connection, one
//! [`LogBacklog`] reading and the source's block state) and sets the [`ReadPermits`] limit from
//! the [`Controller`], from 0 (paused) to `max_connections`. Each chunk read registers its
//! connection's backend pid with an id of its own; with `yield_to_ddl` (independent of
//! `enabled`: with the throttle off the query only looks for waiting sessions), a read another
//! session waits on is cancelled if it is still the read that was registered when the query
//! started: its future is dropped (the transaction rolls back) and its connection closed, and
//! the range redoes it after its backoff like an abandoned chunk. The manager records `Running`
//! when it starts, replacing a record an earlier leader left. Each change of the state is logged and
//! recorded with [`BackfillStore::record_throttle`]; once no backfill runs the limit goes back
//! to `max_connections`.
//!
//! Every chunk resolves the key again at its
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
//! [`BackfillStore::chunk_done`] is called per range in the range's chunk order, and for a chunk
//! only once its emit and every earlier chunk's emit of the range are `Ok`. So each range's
//! persisted cursor always lies over a durable prefix of the range, and a restart (of the process
//! or the backfill) resumes each range from its cursor and never skips a row.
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
//! that reached [`FOLLOWUP_ATTEMPTS`]. Follow-ups are per range, as the store keeps them. A key it evicts again with a partial update is requeued
//! with one more attempt. An abandoned follow-up chunk, or one whose emit failed, is redone like
//! any chunk: its keys stay in the persisted set, with no attempt added. Giving up loses no
//! change, since every change of the key reaches the sink from the stream; it loses only the
//! backfill's full image, so the unchanged TOAST columns stay absent until the key's next full
//! image. Each give-up is counted and logged (the count, not the keys); `walle backfill status`
//! and the API (with `data:read`) show the last given-up keys. The backfill completes only once
//! every range is exhausted with an empty follow-up set.
//!
//! # Failures
//!
//! - An abandoned chunk ([`Abandon`]: lingering commit, history gap), a source error, or a
//!   [`SchemaMismatch`](ChunkError::SchemaMismatch) (at most five in a row; the sixth fails the
//!   backfill) redoes the chunk's range from its durable cursor after a backoff (`retry_backoff`,
//!   doubling to 30 s, reset by every durable chunk of the range); other ranges go on. Every later
//!   pending chunk of the range is dropped first: its window
//!   is closed if it was not dispatched, and its emit is awaited if it was. A redo is a new chunk
//!   with a new snapshot and new positions, never a re-dispatch.
//! - A failed emit redoes the same way, once the destination has recovered (the reconciler was
//!   resumed after the failure), since until then the emitter is poisoned. The destination
//!   recovers at its next stream write; when none came about one backoff later (an idle stream),
//!   the manager asks for an [`IdleRecovery`], which recovers only while every stream write
//!   resolved `Ok`.
//! - A decode error of a chunk row is retried like a schema mismatch, then fails the backfill.
//! - A read cancelled for a waiting session ([`Yielded`](ChunkError::Yielded)) redoes the range
//!   the same way; it never counts toward failing the backfill.
//! - A source failure is recorded as the backfill's error ([`BackfillStore::note_error`], shown by
//!   `walle backfill status` until the next durable chunk) and redone. The tenth in a row of one
//!   class (a SQLSTATE, e.g. a statement timeout) fails the backfill; the connection failing (the
//!   source unreachable) never does.
//! - A [`KeyChanged`](ChunkError::KeyChanged) is retried like a schema mismatch, then fails the
//!   backfill with the reason.
//! - A table that is not published, has no key, or a filter that fails fails the backfill with the
//!   reason.
//! - Distributed mode: once the reader's lease is gone ([`Reconciler::holds_lease`]) a table task
//!   records neither a cursor nor a failure and ends, with every range of it; the new leader owns
//!   the backfill. That check is only the cheap one: a leader can stall after it. So every write to
//!   the store is also fenced there (`backfill:<source>` at the reader's epoch, see "Fencing" in
//!   [`walle_core::backfill`]): the start and its plan, a chunk's progress, the key, a retry
//!   reason, a failure and the throttle's record. Once a newer leader took the source over, the
//!   store refuses them ([`BackfillError::Fenced`]) and changes nothing, and the table task ends
//!   as if it had seen its lease go.
//!
//! The manager never holds the reconciler's lock across an `.await` (every reconciler call is
//! synchronous) and never waits for the stream: stream dispatch only ever takes that lock.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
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
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone, FollowUp, KeySource,
    RangeSpec, RangeState, StartPlan, ThrottleView,
};
use walle_core::emit::AppendGate;
use walle_core::schema::{NewSchema, SchemaError, SchemaRegistry};
use walle_core::{Change, Op, Origin, Position, Row, SourceId};
use walle_telemetry::BackfillMetrics;

use super::chunk::{self, ChunkError, ChunkRead, ChunkRequest, ChunkScope, parse_lsn};
use super::key::{KeyRequest, check_identity_published, read_catalog_indexes, resolve_key};
use super::reconcile::{Abandon, ChunkRow, Insert, Reconciler, WindowId};
use super::sizing::ChunkSizer;
use super::snapshot::PgSnapshot;
use super::throttle::{
    Controller, LogBacklog, SignalRequest, Signals, SourceSignals, ThrottleConfig, ThrottleState,
};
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
#[derive(Debug, Clone, PartialEq)]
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
    /// Key ranges a table is split into when its backfill does not say
    /// ([`Backfill::parallelism`]); 1 reads it in one range.
    pub parallelism: u32,
    /// The fewest estimated rows per range: a table is split into at most `estimated rows /
    /// min_rows_per_range` ranges.
    pub min_rows_per_range: u64,
    /// Chunk reads in flight at once across the source's tables and ranges: each holds one
    /// source connection from its transaction's `BEGIN` to its commit.
    pub max_connections: u32,
    /// How the reads are throttled below `max_connections`.
    pub throttle: ThrottleConfig,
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
            parallelism: 1,
            min_rows_per_range: 100_000,
            max_connections: 4,
            throttle: ThrottleConfig::default(),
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

/// The most ranges a table is split into, whatever a backfill or the config asks.
pub const MAX_PARALLELISM: u32 = 64;

/// How [`SourceConn::probe`] plans a table's key ranges (see [`super::ranges::plan_ranges`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RangeRequest {
    /// The most ranges; 1 plans one range with no statistics read.
    pub parallelism: u32,
    pub min_rows_per_range: u64,
}

/// What [`SourceConn::probe`] found out about a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Probed {
    /// `pg_class.reltuples`; `None` when never analyzed.
    pub estimate: Option<u64>,
    pub key_source: KeySource,
    pub key_columns: Vec<String>,
    /// The key ranges to read the table in, in range order; never empty.
    pub ranges: Vec<RangeSpec>,
}

/// One read-only source connection.
#[async_trait]
pub(crate) trait SourceConn: Send {
    /// `pg_current_snapshot()`.
    async fn snapshot(&mut self) -> Result<PgSnapshot, ChunkError>;

    /// Checks that the table exists, is published and has a key (`declared`, else its own; see
    /// [`resolve_key`]), and that the publication's column list keeps the columns its changes key
    /// by (see [`check_identity_published`]); returns its row estimate, key and key ranges.
    async fn probe(
        &mut self,
        namespace: &str,
        table: &str,
        publication: &str,
        declared: Option<&[String]>,
        ranges: RangeRequest,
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

    /// The connection's backend pid, read when it was opened; `None` when unknown.
    fn backend_pid(&self) -> Option<i32>;

    /// The throttle's source signals (see [`super::throttle::SIGNALS_SQL`]).
    async fn signals(&mut self, req: SignalRequest<'_>) -> Result<SourceSignals, ChunkError>;
}

/// The real source: connections opened like etl's replication connection.
pub(crate) struct PgSourceDb {
    pub config: PgConnectionConfig,
}

#[async_trait]
impl SourceDb for PgSourceDb {
    async fn connect(&self) -> Result<Box<dyn SourceConn>, ChunkError> {
        let mut conn = chunk::connect_source(&self.config).await?;
        let pid: i32 = sqlx::query_scalar("select pg_catalog.pg_backend_pid()")
            .fetch_one(&mut conn)
            .await?;
        // A cancelled chunk read only closes its connection (walle never signals a backend), and a
        // backend notices a closed client only when it writes to it. With this check, a query that
        // writes nothing for a while (a slow scan, a filter calling `pg_sleep`) notices within
        // half a second and ends, releasing its locks. Session-scoped; not supported on every
        // platform (then a cancelled read ends at its next write or its `statement_timeout`).
        if let Err(e) = sqlx::query(
            "select pg_catalog.set_config('client_connection_check_interval', '500', false)",
        )
        .execute(&mut conn)
        .await
        {
            tracing::debug!(error = %e, "client_connection_check_interval is not available on the source");
        }
        Ok(Box::new(PgSourceConn(conn, pid)))
    }
}

struct PgSourceConn(PgConnection, i32);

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
        ranges: RangeRequest,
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
        // -1 (Postgres 14+) or 0 before the first analyze.
        let estimate = (reltuples >= 0.0).then_some(reltuples as u64);
        let ranges = super::ranges::plan_ranges(
            &mut self.0,
            catalog.oid,
            &key,
            ranges.parallelism,
            estimate,
            ranges.min_rows_per_range,
        )
        .await?;
        Ok(Probed {
            estimate,
            key_source: key.source,
            key_columns: key.names(),
            ranges,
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

    fn backend_pid(&self) -> Option<i32> {
        Some(self.1)
    }

    async fn signals(&mut self, req: SignalRequest<'_>) -> Result<SourceSignals, ChunkError> {
        Ok(super::throttle::read_signals(&mut self.0, req).await?)
    }
}

/// What a chunk's instruments are recorded under: its table, and its range when the backfill
/// has more than one (a one-range backfill records no `range`).
#[derive(Debug, Clone)]
pub(crate) struct ChunkLabels {
    table: String,
    range: Option<u32>,
}

impl ChunkLabels {
    fn new(table: &str, range: Option<u32>) -> Self {
        Self {
            table: table.to_owned(),
            range,
        }
    }

    fn range(&self) -> Option<KeyValue> {
        self.range.map(|no| KeyValue::new("range", i64::from(no)))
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

    /// `source`, `table` and, for a backfill of several ranges, `range`.
    fn labelled(&self, labels: &ChunkLabels) -> Vec<KeyValue> {
        let mut attributes = self.table(&labels.table).to_vec();
        attributes.extend(labels.range());
        attributes
    }

    /// `source`, `extra` and, for a backfill of several ranges, `range`.
    fn sourced(&self, labels: &ChunkLabels, extra: Option<KeyValue>) -> Vec<KeyValue> {
        let mut attributes = vec![self.source.clone()];
        attributes.extend(extra);
        attributes.extend(labels.range());
        attributes
    }

    fn emitted(&self, labels: &ChunkLabels, rows: u64, evicted: u64) {
        let attributes = self.labelled(labels);
        self.metrics.rows.add(rows, &attributes);
        self.metrics.evicted.add(evicted, &attributes);
        self.chunk(labels, "emitted", None);
    }

    /// One chunk outcome: `emitted`, `abandoned` (with its `reason`) or `failed`.
    fn chunk(&self, labels: &ChunkLabels, outcome: &'static str, reason: Option<&'static str>) {
        let mut attributes = self.labelled(labels);
        attributes.push(KeyValue::new("outcome", outcome));
        attributes.extend(reason.map(|reason| KeyValue::new("reason", reason)));
        self.metrics.chunks.add(1, &attributes);
    }

    /// `n` follow-up keys with `outcome` (`queued`, `emitted`, `absent`, `requeued`, `gave_up`).
    fn followups(&self, labels: &ChunkLabels, outcome: &'static str, n: u64) {
        if n == 0 {
            return;
        }
        let mut attributes = self.labelled(labels);
        attributes.push(KeyValue::new("outcome", outcome));
        self.metrics.followups.add(n, &attributes);
    }

    /// The size of one chunk read: the received text of its replicated columns.
    fn chunk_bytes(&self, labels: &ChunkLabels, bytes: u64) {
        self.metrics
            .chunk_bytes
            .record(bytes as f64, &self.sourced(labels, None));
    }

    fn phase(&self, labels: &ChunkLabels, phase: &'static str, elapsed: Duration) {
        self.metrics.chunk_duration.record(
            elapsed.as_secs_f64(),
            &self.sourced(labels, Some(KeyValue::new("phase", phase))),
        );
    }

    fn active(&self, running: usize) {
        self.metrics.active.record(
            i64::try_from(running).unwrap_or(i64::MAX),
            std::slice::from_ref(&self.source),
        );
    }

    fn ranges_active(&self, running: usize) {
        self.metrics.ranges_active.record(
            i64::try_from(running).unwrap_or(i64::MAX),
            std::slice::from_ref(&self.source),
        );
    }

    /// The throttle's limit and state after a step.
    fn throttle(&self, limit: u32, state: &ThrottleState) {
        let source = std::slice::from_ref(&self.source);
        self.metrics.throttle_limit.record(i64::from(limit), source);
        self.metrics.throttle_state.record(state.code(), source);
    }

    /// One interval in which `signal` lowered or paused the reads.
    fn throttle_event(&self, signal: &'static str) {
        self.metrics
            .throttle_events
            .add(1, &[self.source.clone(), KeyValue::new("signal", signal)]);
    }

    /// One interval in which the configured `signal` could not be read.
    fn throttle_unavailable(&self, signal: &'static str) {
        self.metrics
            .throttle_signal_unavailable
            .add(1, &[self.source.clone(), KeyValue::new("signal", signal)]);
    }

    fn estimated(&self, table: &str, rows: u64) {
        self.metrics
            .estimated_rows
            .record(i64::try_from(rows).unwrap_or(i64::MAX), &self.table(table));
    }
}

/// The source connections chunk reads use: at most `limit` reads hold one at once, each from
/// its chunk transaction's `BEGIN` to its commit, so a chunk waiting for the stream frontier
/// holds none. Idle connections are kept for the next read, up to the limit.
pub(crate) struct ReadPermits {
    db: Arc<dyn SourceDb>,
    semaphore: Arc<Semaphore>,
    /// The limit, and how many permits still to forget as they come back (after the limit
    /// went down while they were held).
    limit: Mutex<(u32, u32)>,
    idle: Mutex<Vec<Box<dyn SourceConn>>>,
}

/// One chunk read's right to a source connection; see [`ReadPermits`].
pub(crate) struct ReadPermit<'a> {
    permits: &'a ReadPermits,
    permit: Option<OwnedSemaphorePermit>,
}

impl ReadPermits {
    pub fn new(db: Arc<dyn SourceDb>, limit: u32) -> Self {
        let limit = limit.clamp(1, MAX_PARALLELISM);
        Self {
            db,
            semaphore: Arc::new(Semaphore::new(limit as usize)),
            limit: Mutex::new((limit, 0)),
            idle: Mutex::new(Vec::new()),
        }
    }

    /// Waits for a free connection slot.
    pub async fn acquire(&self) -> ReadPermit<'_> {
        let permit = Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .expect("the read semaphore is never closed");
        ReadPermit {
            permits: self,
            permit: Some(permit),
        }
    }

    /// Changes how many reads may hold a connection at once (0 to 64; 0 lets no new read
    /// start). Reads holding one keep it; lowering the limit takes effect as they finish.
    pub fn set_limit(&self, n: u32) {
        let n = n.min(MAX_PARALLELISM);
        let mut limit = self.limit.lock().unwrap_or_else(PoisonError::into_inner);
        let (current, debt) = *limit;
        if n > current {
            let raise = n - current;
            let repaid = raise.min(debt);
            self.semaphore.add_permits((raise - repaid) as usize);
            *limit = (n, debt - repaid);
        } else {
            let lower = current - n;
            let forgotten = self.semaphore.forget_permits(lower as usize) as u32;
            *limit = (n, debt + (lower - forgotten));
            let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
            idle.truncate(n as usize);
        }
    }
}

impl ReadPermits {
    /// Closes the idle connections: no backfill runs, so none is kept open in between.
    fn clear_idle(&self) {
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

impl ReadPermit<'_> {
    /// An idle connection, or a new one.
    pub async fn conn(&mut self) -> Result<Box<dyn SourceConn>, ChunkError> {
        let idle = self
            .permits
            .idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
        match idle {
            Some(conn) => Ok(conn),
            None => self.permits.db.connect().await,
        }
    }

    /// Keeps a connection whose last transaction ended cleanly for the next read. A connection
    /// that failed, or whose read was dropped mid-query, is dropped instead (never put back).
    pub fn put_back(&mut self, conn: Box<dyn SourceConn>) {
        let limit = self
            .permits
            .limit
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .0;
        let mut idle = self
            .permits
            .idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if idle.len() < limit as usize {
            idle.push(conn);
        }
    }
}

impl Drop for ReadPermit<'_> {
    fn drop(&mut self) {
        let Some(permit) = self.permit.take() else {
            return;
        };
        // Released or forgotten under the lock: a `set_limit` in between would record a debt for
        // this permit and then see it released anyway, one read too many.
        let mut limit = self
            .permits
            .limit
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        #[cfg(test)]
        before_release();
        if limit.1 > 0 {
            limit.1 -= 1;
            permit.forget();
        } else {
            drop(permit);
        }
        drop(limit);
    }
}

#[cfg(test)]
thread_local! {
    /// Runs in [`ReadPermit::drop`] right before its permit is released or forgotten.
    static BEFORE_RELEASE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
fn before_release() {
    if let Some(hook) = BEFORE_RELEASE.with(|h| h.borrow_mut().take()) {
        hook();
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
    /// The source's `discard: block` state: the throttle pauses the reads while it holds.
    pub gate: AppendGate,
    /// walle's own backlog of the source, a throttle signal; `None` reads none.
    pub backlog: Option<Arc<dyn LogBacklog>>,
}

/// Shared by the manager loop and its table tasks.
struct Ctx {
    parts: ManagerParts,
    /// The slot's last polled `confirmed_flush_lsn`; 0 until known.
    slot_frontier: watch::Sender<u64>,
    limiter: Option<Limiter>,
    /// The source connections of chunk reads (and table probes).
    permits: ReadPermits,
    /// Ranges being read across the source's tables.
    ranges_active: AtomicUsize,
    /// The chunk reads running now, by their connection's backend pid: each read's own id (a
    /// pooled connection serves many reads under one pid) and the token that cancels it (the
    /// throttle's `yield_to_ddl`).
    reads: Mutex<HashMap<i32, (u64, CancellationToken)>>,
    /// The id of the next chunk read registered in `reads`.
    next_read: std::sync::atomic::AtomicU64,
}

/// Keeps one chunk read in [`Ctx::reads`] until dropped.
struct RunningRead<'a> {
    ctx: &'a Ctx,
    pid: i32,
    id: u64,
}

impl<'a> RunningRead<'a> {
    fn new(ctx: &'a Ctx, pid: i32, cancel: CancellationToken) -> Self {
        let id = ctx.next_read.fetch_add(1, Ordering::SeqCst);
        ctx.reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(pid, (id, cancel));
        Self { ctx, pid, id }
    }
}

impl Drop for RunningRead<'_> {
    fn drop(&mut self) {
        let mut reads = self
            .ctx
            .reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if reads.get(&self.pid).is_some_and(|(id, _)| *id == self.id) {
            reads.remove(&self.pid);
        }
    }
}

/// Counts one range being read (`walle.backfill.ranges.active`) until dropped.
struct ActiveRange(Arc<Ctx>);

impl ActiveRange {
    fn new(ctx: &Arc<Ctx>) -> Self {
        let n = ctx.ranges_active.fetch_add(1, Ordering::SeqCst) + 1;
        ctx.parts.recorder.ranges_active(n);
        Self(Arc::clone(ctx))
    }
}

impl Drop for ActiveRange {
    fn drop(&mut self) {
        let n = self.0.ranges_active.fetch_sub(1, Ordering::SeqCst) - 1;
        self.0.parts.recorder.ranges_active(n);
    }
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
        let permits = ReadPermits::new(Arc::clone(&parts.db), parts.config.max_connections);
        Self {
            ctx: Arc::new(Ctx {
                parts,
                slot_frontier: watch::Sender::new(0),
                limiter,
                permits,
                ranges_active: AtomicUsize::new(0),
                reads: Mutex::new(HashMap::new()),
                next_read: std::sync::atomic::AtomicU64::new(0),
            }),
        }
    }

    /// Runs until `shutdown` fires; then deactivates the reconciler.
    pub async fn run(self, shutdown: CancellationToken) {
        let max = self
            .ctx
            .parts
            .config
            .max_connections
            .clamp(1, MAX_PARALLELISM);
        let mut sched = Scheduler {
            throttle: ThrottleRun {
                controller: Controller::new(max),
                recorded: None,
                logged: ThrottleState::Running,
                unavailable_logged: HashSet::new(),
                signals_failing: false,
            },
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
    throttle: ThrottleRun,
}

/// The throttle's state across intervals.
struct ThrottleRun {
    controller: Controller,
    /// The view last recorded in the store; `None` before the first record, or after a failed
    /// one (so the next interval writes again).
    recorded: Option<ThrottleView>,
    /// The state last logged.
    logged: ThrottleState,
    /// The signals already logged as unavailable.
    unavailable_logged: HashSet<&'static str>,
    /// The last signal query failed (logged at WARN once until one succeeds).
    signals_failing: bool,
}

impl Scheduler {
    async fn run(&mut self) {
        let config = &self.ctx.parts.config;
        let mut poll = tokio::time::interval(config.poll_interval);
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut frontier = tokio::time::interval(config.frontier_poll);
        frontier.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // The throttle ticks when it adapts the limit, or only to yield to DDL: the two are
        // independent settings.
        let throttling = config.throttle.enabled || config.throttle.yield_to_ddl;
        let mut throttle =
            tokio::time::interval(config.throttle.interval.max(Duration::from_millis(10)));
        throttle.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // A record left by an earlier leader or process (stopped while throttled) is replaced at
        // once, even while no backfill runs.
        let max = self.throttle.controller.max();
        self.throttle_settled(max, ThrottleState::Running).await;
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
                        self.ctx.permits.clear_idle();
                        self.active = false;
                        if throttling {
                            self.throttle_idle().await;
                        }
                    }
                }
                _ = poll.tick() => self.schedule().await,
                _ = frontier.tick(), if self.active => self.poll_frontier().await,
                _ = throttle.tick(), if self.active && throttling => self.throttle_step().await,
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

    /// One throttle interval: reads the signals, sets the read limit, cancels the chunk reads
    /// another session waits on (`yield_to_ddl`), and records and logs a changed state.
    async fn throttle_step(&mut self) {
        let ctx = Arc::clone(&self.ctx);
        let parts = &ctx.parts;
        let cfg = &parts.config.throttle;
        // A signal read never holds up the scheduler (and the frontier poll) for long.
        let wait = cfg
            .interval
            .clamp(Duration::from_secs(1), Duration::from_secs(10));
        // `enabled: false` reads only what yielding needs: the sessions waiting on walle's reads.
        let load = cfg.enabled;
        // The reads registered now, each by its own id: a read observed blocking is cancelled
        // only if it is still the one on its connection.
        let observed: HashMap<i32, u64> = if cfg.yield_to_ddl {
            ctx.reads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .map(|(pid, (id, _))| (*pid, *id))
                .collect()
        } else {
            HashMap::new()
        };
        let pids: Vec<i32> = observed.keys().copied().collect();
        let req = SignalRequest {
            slot: &parts.slot,
            chunk_pids: &pids,
            load,
            replay_lag: cfg.max_replay_lag.is_some(),
        };
        let read = match self.aux().await {
            Ok(conn) => match tokio::time::timeout(wait, conn.signals(req)).await {
                Ok(read) => read.map_err(|e| e.to_string()),
                Err(_) => Err(format!("no answer within {wait:?}")),
            },
            Err(e) => Err(e.to_string()),
        };
        let source = match read {
            Ok(source) => {
                self.throttle.signals_failing = false;
                source
            }
            Err(error) => {
                if self.throttle.signals_failing {
                    tracing::debug!(source = %parts.source_id, %error, "reading the backfill throttle signals failed");
                } else {
                    tracing::warn!(source = %parts.source_id, %error, "reading the backfill throttle signals failed; the source's signals are ignored until they can be read");
                    self.throttle.signals_failing = true;
                }
                self.aux = None;
                SourceSignals::default()
            }
        };
        let log_backlog = match &parts.backlog {
            Some(_) if !load => None,
            Some(backlog) => {
                match tokio::time::timeout(wait, backlog.fraction(&parts.source_id)).await {
                    Ok(Ok(fraction)) => fraction,
                    Ok(Err(e)) => {
                        tracing::debug!(source = %parts.source_id, error = %e, "reading walle's backlog for the throttle failed");
                        None
                    }
                    Err(_) => {
                        tracing::debug!(source = %parts.source_id, "reading walle's backlog for the throttle timed out");
                        None
                    }
                }
            }
            None => None,
        };
        let configured = |signal: &str| match signal {
            super::throttle::signal::ACTIVE_BACKENDS => cfg.max_active_backends.is_some(),
            super::throttle::signal::QUERY_AGE => cfg.max_query_age.is_some(),
            super::throttle::signal::REPLAY_LAG => cfg.max_replay_lag.is_some(),
            _ => true,
        };
        for &hidden in source.hidden.iter().filter(|s| configured(s)) {
            parts.recorder.throttle_unavailable(hidden);
            if self.throttle.unavailable_logged.insert(hidden) {
                tracing::warn!(
                    source = %parts.source_id,
                    signal = hidden,
                    "backfill throttle signal unavailable: the source role cannot read other sessions' statistics, so it is ignored (granting the role pg_monitor makes it readable)"
                );
            }
        }
        let signals = Signals {
            slot_lag: source.slot_lag,
            active_backends: source.active_backends,
            lock_waiters: source.lock_waiters,
            longest_query: source.longest_query,
            replay_lag: source.replay_lag,
            log_backlog,
            log_blocked: load && parts.gate.blocked().is_some(),
            ddl_waiting_on: source.ddl_waiting_on,
        };
        // Disabled, no signal limits the reads: the controller only pauses them for a yield.
        let unlimited;
        let step_cfg = if load {
            cfg
        } else {
            unlimited = ThrottleConfig {
                max_slot_lag: None,
                max_active_backends: None,
                max_lock_waiters: None,
                max_query_age: None,
                max_log_backlog: None,
                max_replay_lag: None,
                ..cfg.clone()
            };
            &unlimited
        };
        let (limit, state) = self.throttle.controller.step(&signals, step_cfg);
        ctx.permits.set_limit(limit);
        for &signal in self.throttle.controller.acted() {
            parts.recorder.throttle_event(signal);
        }
        if cfg.yield_to_ddl && !signals.ddl_waiting_on.is_empty() {
            let reads = ctx.reads.lock().unwrap_or_else(PoisonError::into_inner);
            for pid in &signals.ddl_waiting_on {
                // The read seen blocking may have ended since, and its connection serve another.
                if let Some((_, cancel)) = reads
                    .get(pid)
                    .filter(|(id, _)| observed.get(pid) == Some(id))
                {
                    tracing::info!(source = %parts.source_id, pid, "cancelling a backfill chunk read: another session waits on a lock it holds; it is read again after a backoff");
                    cancel.cancel();
                }
            }
        }
        self.throttle_settled(limit, state).await;
    }

    /// No backfill runs: the reads go back to `max_connections`.
    async fn throttle_idle(&mut self) {
        self.throttle.controller.reset();
        let max = self.throttle.controller.max();
        self.ctx.permits.set_limit(max);
        self.throttle_settled(max, ThrottleState::Running).await;
    }

    /// Records the throttle's limit and state: metrics always, a log line and the store's
    /// record when the state changed.
    async fn throttle_settled(&mut self, limit: u32, state: ThrottleState) {
        let parts = &self.ctx.parts;
        let max = self.throttle.controller.max();
        parts.recorder.throttle(limit, &state);
        if state != self.throttle.logged {
            match &state {
                ThrottleState::Running => {
                    tracing::info!(source = %parts.source_id, limit, "backfill reads run at their full limit again");
                }
                ThrottleState::Throttled { reasons } => {
                    tracing::info!(source = %parts.source_id, limit, max, ?reasons, "backfill reads throttled");
                }
                ThrottleState::Paused { reasons } => {
                    tracing::info!(source = %parts.source_id, max, ?reasons, "backfill reads paused");
                }
            }
            self.throttle.logged = state.clone();
        }
        let view = state.view(limit, max);
        if self
            .throttle
            .recorded
            .as_ref()
            .is_some_and(|recorded| !recorded.differs(&view))
            || !parts.reconciler.holds_lease()
        {
            return;
        }
        let fence = parts.reconciler.backfill_fence();
        // This runs outside the scheduler's select (at its start even before it), so a write that
        // waits must not hold up a stop. Dropping it rolls it back.
        let written = tokio::select! {
            biased;
            () = self.shutdown.cancelled() => return,
            written = parts.store.record_throttle(&parts.source_id, &view, fence.as_ref()) => written,
        };
        match written {
            Ok(()) => self.throttle.recorded = Some(view),
            Err(e @ BackfillError::Fenced { .. }) => {
                tracing::debug!(source = %parts.source_id, error = %e, "backfill throttle state not recorded: a newer reader leads the source");
                self.throttle.recorded = None;
            }
            Err(e) => {
                tracing::warn!(source = %parts.source_id, error = %e, "recording the backfill throttle state failed; retrying at the next interval");
                self.throttle.recorded = None;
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
                Ok(ranges) => ranges.run().await,
                Err(end) => end,
            },
        }
    }

    /// Validates the table and starts the backfill.
    async fn start(self) -> Result<Ranges, TableEnd> {
        let parts = &self.ctx.parts;
        let b = &self.backfill;
        let labels = ChunkLabels::new(&b.table, None);
        // The ranges read at once: the backfill's own parallelism, else the config's.
        let parallelism = b
            .parallelism
            .unwrap_or(parts.config.parallelism)
            .clamp(1, MAX_PARALLELISM);
        // A backfill with a stored plan keeps it: plan nothing (no statistics read).
        let request = RangeRequest {
            parallelism: if b.ranges.is_empty() { parallelism } else { 1 },
            min_rows_per_range: parts.config.min_rows_per_range,
        };
        let probed = {
            // A probe uses a chunk read's connection, so it counts in the source's budget too.
            let mut permit = self.ctx.permits.acquire().await;
            let mut conn = permit.conn().await.map_err(|e| {
                tracing::warn!(backfill = %b.id, error = %e, "backfill cannot connect to the source");
                TableEnd::Retry
            })?;
            let probed = conn
                .probe(
                    &b.namespace,
                    &b.table,
                    &parts.publication,
                    b.key.as_deref(),
                    request,
                )
                .await;
            if probed.is_ok() {
                permit.put_back(conn);
            }
            probed
        };
        let probed = match probed {
            Ok(probed) => probed,
            Err(e @ (ChunkError::NotPublished | ChunkError::NoKey(_))) => {
                parts.recorder.chunk(&labels, "failed", None);
                return Err(fail(parts, &b.id, &e.to_string()).await);
            }
            Err(e) => {
                tracing::warn!(backfill = %b.id, error = %e, "backfill validation failed; retrying");
                return Err(note_retry(parts, &b.id, &e.to_string()).await);
            }
        };
        let estimate = probed.estimate;
        // The planned ranges, in the key the table resolved to.
        let plan = StartPlan {
            key_source: probed.key_source,
            key_columns: probed.key_columns,
            ranges: probed.ranges,
        };
        let fence = parts.reconciler.backfill_fence();
        let started = match parts
            .store
            .start(&b.id, estimate, plan, fence.as_ref())
            .await
        {
            Ok(started) if started.state == BackfillState::Running => started,
            Ok(_) | Err(BackfillError::InvalidTransition { .. } | BackfillError::NotFound(_)) => {
                return Err(TableEnd::Stopped);
            }
            Err(e @ BackfillError::Fenced { .. }) => {
                return Err(fenced_out(&b.id, &e));
            }
            Err(e) => {
                tracing::warn!(backfill = %b.id, error = %e, "starting the backfill failed");
                return Err(TableEnd::Retry);
            }
        };
        if let Some(estimate) = estimate {
            parts.recorder.estimated(&b.table, estimate);
        }
        tracing::info!(backfill = %b.id, table = %format!("{}.{}", b.namespace, b.table), ?estimate, ranges = started.ranges.len().max(1), parallelism, "backfill running");
        // The durable state of the ranges not yet settled, in range order: a resume picks up each
        // one's cursor and the keys still to read again.
        let mut ranges = started.ranges;
        ranges.sort_by_key(|r| r.spec.no);
        if ranges.is_empty() {
            let mut range = RangeState::new(RangeSpec {
                no: 0,
                lo: None,
                hi: None,
            });
            range.cursor = started.cursor;
            ranges.push(range);
        }
        // Only a backfill of several ranges labels its chunk instruments with the range.
        let multi = ranges.len() > 1;
        // Every range settled is a completed backfill; should the store say otherwise, the last
        // range is run (it reads nothing) rather than none.
        let last = ranges.last().cloned().expect("one range at least");
        let mut unsettled: VecDeque<RangeState> =
            ranges.into_iter().filter(|r| !r.is_settled()).collect();
        if unsettled.is_empty() {
            unsettled.push_back(last);
        }
        // The recorded key (the first writer's); a backfill planned before key strategies has no
        // columns recorded, and read in its primary key.
        let key_source = started.key_source.unwrap_or(KeySource::PrimaryKey);
        let key_columns = started.key_columns;
        // Stops every range: the backfill was stopped, or one range ended the table.
        let halt = self.stop.child_token();
        let backfill = Arc::new(self.backfill);
        let queue = unsettled
            .into_iter()
            .map(|range| {
                let labels = ChunkLabels::new(&backfill.table, multi.then_some(range.spec.no));
                RangeRun {
                    key_source,
                    key_columns: key_columns.clone(),
                    ctx: Arc::clone(&self.ctx),
                    stop: halt.clone(),
                    shutdown: self.shutdown.clone(),
                    next_after: range.cursor.clone(),
                    durable: range.cursor.clone(),
                    backfill: Arc::clone(&backfill),
                    exhausted: range.exhausted,
                    range,
                    labels,
                    pending: VecDeque::new(),
                    inflight: FuturesUnordered::new(),
                    reading: None,
                    next_seq: 0,
                    abort: CancellationToken::new(),
                    redo: None,
                    backoff: Backoff::new(parts.config.retry_backoff),
                    mismatches: 0,
                    failures: None,
                    version: None,
                    sizer: ChunkSizer::new(parts.config.chunk_bytes, parts.config.chunk_size),
                }
            })
            .collect();
        Ok(Ranges {
            ctx: Arc::clone(&self.ctx),
            backfill,
            queue,
            parallelism: parallelism as usize,
            halt,
            shutdown: self.shutdown,
        })
    }
}

/// The ranges of one running table: up to `parallelism` of them read at once, each by its own
/// [`RangeRun`], the rest in range order as earlier ones settle.
struct Ranges {
    ctx: Arc<Ctx>,
    backfill: Arc<Backfill>,
    /// The ranges not started yet, in range order.
    queue: VecDeque<RangeRun>,
    parallelism: usize,
    /// Cancelled to stop every range (also by the backfill's stop, its parent).
    halt: CancellationToken,
    shutdown: CancellationToken,
}

impl Ranges {
    async fn run(mut self) -> TableEnd {
        let mut running: FuturesUnordered<BoxFuture<'static, Option<TableEnd>>> =
            FuturesUnordered::new();
        loop {
            while running.len() < self.parallelism
                && let Some(range) = self.queue.pop_front()
            {
                tracing::debug!(backfill = %self.backfill.id, range = range.range.spec.no, "backfill range started");
                let active = ActiveRange::new(&self.ctx);
                running.push(
                    async move {
                        let end = range.run().await;
                        drop(active);
                        end
                    }
                    .boxed(),
                );
            }
            let Some(end) = running.next().await else {
                // Every range settled, yet the store did not complete the backfill: nothing is
                // left to read, so wait for a stop.
                tracing::warn!(backfill = %self.backfill.id, "every backfill range is settled but the backfill did not complete");
                return tokio::select! {
                    biased;
                    () = self.shutdown.cancelled() => TableEnd::Shutdown,
                    () = self.halt.cancelled() => TableEnd::Stopped,
                };
            };
            // `None`: that range settled; the next one (if any) starts above.
            if let Some(end) = end {
                // Completed, failed, stopped, lease lost or shut down: every other range stops
                // (closes its undispatched chunks, awaits its dispatched ones) and writes nothing.
                self.halt.cancel();
                while running.next().await.is_some() {}
                return end;
            }
        }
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

/// How a table ends when the store refused a write of it as [`Fenced`](BackfillError::Fenced): a
/// newer reader leads the source and owns the backfill, so nothing more is recorded.
fn fenced_out(id: &str, e: &BackfillError) -> TableEnd {
    tracing::warn!(backfill = %id, error = %e, "backfill write refused: a newer reader leads the source");
    TableEnd::Shutdown
}

/// A table that could not start (its probe or planning failed transiently) is retried at the next
/// poll: records `reason` on the backfill, so `walle backfill status` shows why it stays pending.
/// A stale leader (distributed mode) records nothing; a backfill no longer pending or running
/// stops.
async fn note_retry(parts: &ManagerParts, id: &str, reason: &str) -> TableEnd {
    if !parts.reconciler.holds_lease() {
        return TableEnd::Retry;
    }
    let fence = parts.reconciler.backfill_fence();
    match parts.store.note_error(id, reason, fence.as_ref()).await {
        Ok(_) => TableEnd::Retry,
        Err(e @ BackfillError::Fenced { .. }) => fenced_out(id, &e),
        Err(BackfillError::InvalidTransition { .. } | BackfillError::NotFound(_)) => {
            TableEnd::Stopped
        }
        Err(e) => {
            tracing::warn!(backfill = %id, error = %e, "recording the backfill retry reason failed");
            TableEnd::Retry
        }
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
        Err(e @ BackfillError::Fenced { .. }) => fenced_out(id, &e),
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

/// The chunk pipeline of one key range of a running table: everything of the range's own (its
/// cursor, pending chunks, follow-ups, redo, backoff and sizer), so a redo of one range never
/// touches another's.
struct RangeRun {
    ctx: Arc<Ctx>,
    backfill: Arc<Backfill>,
    /// The table's halt: the backfill was stopped, or another range ended the table.
    stop: CancellationToken,
    shutdown: CancellationToken,
    /// The persisted cursor: every row of the range up to it is durable.
    durable: Option<Vec<Option<String>>>,
    /// Where the next read starts.
    next_after: Option<Vec<Option<String>>>,
    /// A read returned the range's last chunk.
    exhausted: bool,
    /// The range, as last persisted: its follow-up set (the keys to read again, oldest first)
    /// and whether its scan is exhausted.
    range: RangeState,
    /// What the range's chunk instruments are recorded under.
    labels: ChunkLabels,
    pending: VecDeque<Pending>,
    inflight: FuturesUnordered<InsertFuture>,
    reading: Option<BoxFuture<'static, ReadDone>>,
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

impl RangeRun {
    /// Reads the range to its end; `None` once it is settled (and the backfill not completed),
    /// else how the table ends.
    async fn run(mut self) -> Option<TableEnd> {
        let reconciler = Arc::clone(&self.ctx.parts.reconciler);
        let frontier_poll = self.ctx.parts.config.frontier_poll;
        let max_pending = self.ctx.parts.config.max_pending_chunks.max(1) as usize;
        let recovery = Arc::clone(&self.ctx.parts.recovery);
        let retry_backoff = self.ctx.parts.config.retry_backoff;
        loop {
            // The range is done and nothing of it is in flight.
            if self.range.is_settled()
                && self.redo.is_none()
                && self.pending.is_empty()
                && self.reading.is_none()
                && self.inflight.is_empty()
            {
                tracing::debug!(backfill = %self.backfill.id, range = self.range.spec.no, "backfill range settled");
                return None;
            }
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
                () = self.shutdown.cancelled() => return Some(TableEnd::Shutdown),
                () = self.stop.cancelled() => {
                    self.drop_pending().await;
                    return Some(TableEnd::Stopped);
                }
                Some((seq, inserted)) = self.inflight.next(), if !self.inflight.is_empty() => {
                    self.inserted(seq, inserted);
                    if let Some(end) = self.advance().await {
                        return Some(end);
                    }
                }
                Some(done) = OptionFuture::from(self.reading.as_mut()), if self.reading.is_some() => {
                    self.reading = None;
                    if let Some(end) = self.read_done(done).await {
                        return Some(end);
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
        let after = self.next_after.clone();
        let namespace = self.backfill.namespace.clone();
        let table = self.backfill.table.clone();
        let filter = self.backfill.filter.clone();
        let declared = self.backfill.key.clone();
        let key_source = self.key_source;
        let key_columns = self.key_columns.clone();
        let spec = self.range.spec.clone();
        let limit = self.sizer.limit();
        self.reading = Some(
            async move {
                let parts = &ctx.parts;
                if let Some(limiter) = &ctx.limiter {
                    limiter.ready().await;
                }
                // Held from before the chunk transaction's BEGIN to its commit, released before
                // the chunk waits for the stream frontier.
                let mut permit = ctx.permits.acquire().await;
                let started = Instant::now();
                let mut conn = match permit.conn().await {
                    Ok(conn) => conn,
                    Err(e) => {
                        return ReadDone {
                            seq,
                            followup,
                            window: None,
                            stream_version: None,
                            elapsed: started.elapsed(),
                            result: Err(e),
                        };
                    }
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
                // Cancelled by the throttle when another session waits on a lock the read holds.
                let cancel = CancellationToken::new();
                let registered = conn
                    .backend_pid()
                    .map(|pid| RunningRead::new(&ctx, pid, cancel.clone()));
                let read = conn.read_chunk(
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
                        range: Some(&spec),
                    },
                    stream.map(|(schema, _)| schema),
                    seeded,
                );
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => Err(ChunkError::Yielded),
                    read = read => read,
                };
                drop(registered);
                // A failed or cancelled read may leave the connection mid-query: closed, which
                // also ends a yielded read's query on the source (its transaction rolls back) and
                // releases its locks. Any other ending (rows read, or a refusal decided at the
                // snapshot) left it idle.
                if matches!(result, Err(ChunkError::Source(_) | ChunkError::Yielded)) {
                    drop(conn);
                } else {
                    permit.put_back(conn);
                }
                drop(permit);
                ReadDone {
                    seq,
                    followup,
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
        let labels = self.labels.clone();
        parts.recorder.phase(&labels, "select", done.elapsed);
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
        parts.recorder.chunk_bytes(&labels, read.bytes);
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
            parts.recorder.chunk(&labels, "abandoned", Some(reason));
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
            parts.recorder.emitted(&labels, 0, 0);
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
                    self.ctx.parts.recorder.chunk(&labels, "failed", None);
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
                labels,
            )
            .boxed(),
        );
        None
    }

    async fn read_failed(&mut self, e: ChunkError) -> Option<TableEnd> {
        let ctx = Arc::clone(&self.ctx);
        let parts = &ctx.parts;
        let labels = self.labels.clone();
        let table = &labels;
        match e {
            ChunkError::Yielded => {
                // Not a failure: the chunk gave way to another session's lock, and is read again.
                parts
                    .recorder
                    .chunk(table, "abandoned", Some("yield_to_ddl"));
                tracing::debug!(backfill = %self.backfill.id, "chunk read cancelled for a waiting session; redoing it");
                self.start_redo(None);
                None
            }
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
                let fence = parts.reconciler.backfill_fence();
                match parts
                    .store
                    .note_error(&self.backfill.id, &message, fence.as_ref())
                    .await
                {
                    Ok(_) => {}
                    Err(e @ BackfillError::Fenced { .. }) => {
                        self.drop_pending().await;
                        return Some(fenced_out(&self.backfill.id, &e));
                    }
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
        let fence = parts.reconciler.backfill_fence();
        match parts
            .store
            .record_key(
                &self.backfill.id,
                read.key_source,
                read.key_columns.clone(),
                fence.as_ref(),
            )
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
            Err(e @ BackfillError::Fenced { .. }) => {
                self.drop_pending().await;
                Some(fenced_out(&self.backfill.id, &e))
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
                    replay: None,
                    output_index: 0,
                    enriched: None,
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
                // A stale leader (distributed mode): its emits were durable, but the new leader
                // records the progress now (D6 audit). The store's fence refuses what stalls
                // after this check.
                tracing::warn!(backfill = %self.backfill.id, "cursor not recorded: the reader lost its lease");
                self.drop_pending().await;
                return Some(TableEnd::Shutdown);
            }
            let no = self.range.spec.no;
            let fence = self.ctx.parts.reconciler.backfill_fence();
            match self
                .ctx
                .parts
                .store
                .chunk_done(&self.backfill.id, no, done.clone(), fence.as_ref())
                .await
            {
                Ok(mut backfill) => {
                    // The store's range is the persisted follow-up set; one without ranges gets
                    // the same update applied here.
                    let gave_up_before = self.range.gave_up;
                    match backfill.ranges.iter().position(|r| r.spec.no == no) {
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
                            range = no,
                            keys = overflow,
                            "gave up re-reading keys evicted by partial updates: too many are waiting to be read again; their unchanged TOAST columns stay absent until their next full image"
                        );
                    }
                    // The count only: keys are row data, shown by `walle backfill status` and the
                    // API (with `data:read`), not logged.
                    if done.gave_up > 0 {
                        tracing::warn!(
                            backfill = %self.backfill.id,
                            range = no,
                            keys = done.gave_up,
                            attempts = FOLLOWUP_ATTEMPTS,
                            "gave up re-reading keys evicted by partial updates after every attempt; their unchanged TOAST columns stay absent until their next full image (walle backfill status lists the last 100 given-up keys)"
                        );
                    }
                    if let Some(cursor) = done.cursor {
                        self.durable = Some(cursor);
                    }
                    counts.record(&self.ctx.parts.recorder, &self.labels);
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
                Err(e @ BackfillError::Fenced { .. }) => {
                    self.drop_pending().await;
                    return Some(fenced_out(&self.backfill.id, &e));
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
    fn record(&self, recorder: &BackfillRecorder, labels: &ChunkLabels) {
        recorder.followups(labels, "queued", self.queued);
        recorder.followups(labels, "emitted", self.emitted);
        recorder.followups(labels, "absent", self.absent);
        recorder.followups(labels, "requeued", self.requeued);
        recorder.followups(labels, "gave_up", self.gave_up);
    }
}

/// Inserts one chunk: [`Reconciler::try_insert`] until dispatched, then awaits its emit.
async fn insert(
    ctx: Arc<Ctx>,
    abort: CancellationToken,
    seq: u64,
    window: WindowGuard,
    chunk: ChunkRows,
    labels: ChunkLabels,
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
                parts.recorder.phase(&labels, "wait", waiting.elapsed());
                let emitting = Instant::now();
                let result = emit.await;
                parts.recorder.phase(&labels, "emit", emitting.elapsed());
                return match result {
                    Ok(()) => {
                        parts.recorder.emitted(&labels, rows, evicted);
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
                        tracing::warn!(table = %labels.table, range = ?labels.range, error = %e, "backfill chunk emit failed; redoing it after the reader recovers");
                        parts.recorder.chunk(&labels, "failed", None);
                        (seq, Inserted::EmitFailed { recoveries })
                    }
                };
            }
            Insert::NotYet(back) => rows = back,
            Insert::Closed(rows) => {
                tracing::debug!(table = %labels.table, rows = rows.len(), "backfill chunk closed before dispatch");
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
