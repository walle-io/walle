//! `PostgresSource`: an etl pipeline streaming one publication into walle's log.

use std::collections::{BTreeSet, HashMap};
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use etl::{
    config::{
        BatchConfig, InvalidatedSlotBehavior, MemoryBackpressureConfig, PgConnectionConfig,
        PipelineConfig, TableSyncCopyConfig, TcpKeepaliveConfig, TlsConfig,
    },
    error::{ErrorKind, EtlError},
    pipeline::Pipeline,
    schema::{TableId, TableSchema},
    store::PostgresStore,
};
use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::health::ReadyFlag;
use walle_core::{
    SourceId,
    backfill::BackfillStore,
    emit::Emitter,
    schema::SchemaRegistry,
    source::{Source, SourceError},
};

use walle_telemetry::{ClusterMetrics, SourceMetrics};

use crate::backfill::key::{check_identity_published, resolve_key};
use crate::backfill::manager::{
    BackfillConfig, BackfillRecorder, Manager, ManagerParts, PgSourceDb, SeededSchemas,
};
use crate::backfill::reconcile::Reconciler;
use crate::destination::{IdleRecovery, InFlight, Recorder, StreamSchemas, WalleDestination};
use crate::seed;
use crate::store::SeededStore;

#[derive(Debug, Clone)]
pub struct PostgresSourceConfig {
    pub source_id: SourceId,
    /// The source database. walle writes nothing here beyond the replication slot.
    pub connection_url: String,
    pub publication: String,
    /// walle's own database; etl's state store lives here.
    pub system_db_url: String,
    /// etl pipeline id, which names the replication slot; stable per source.
    pub pipeline_id: String,
    /// Longest a partially filled batch waits before it is written.
    pub batch_max_fill_ms: u64,
    /// Most batches whose log emits may be in flight at once (1..=16). 1 makes every batch
    /// durable before the next is dispatched.
    pub max_in_flight: u32,
    /// Pause reading while memory use is high. `None` (the default) never pauses.
    pub memory_backpressure: Option<MemoryBackpressure>,
}

/// Pause reading from the slot while memory use is at or above `pause_ratio` of capacity, and
/// resume once it drops below `resume_ratio`.
///
/// Capacity is the cgroup limit on Linux when one applies, otherwise all of the host's memory
/// (always on macOS), so on a busy host a pause can last indefinitely.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MemoryBackpressure {
    pub pause_ratio: f32,
    pub resume_ratio: f32,
}

impl PostgresSourceConfig {
    /// Measured best of fill 10, 20 and 50 ms at 50k changes/s (HANDOFF, Bench v2): smaller
    /// windows made more, smaller batches and did not lower the median p99 beyond its spread.
    pub const DEFAULT_BATCH_MAX_FILL_MS: u64 = 50;
    /// Measured: 1 and 2 are within each other's spread; 1 keeps the acknowledged position
    /// closest to the stream and the smallest replay after a crash.
    pub const DEFAULT_MAX_IN_FLIGHT: u32 = 1;
}

/// One initial-snapshot request: backfills of every published table, created when the reader
/// starts and only the first time for its `key`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitialSnapshot {
    /// The idempotency marker: `"source"`, or `"pipeline:<id>"`.
    pub key: String,
    /// The pipelines that receive the rows; `None` is every pipeline of the source.
    pub pipelines: Option<Vec<String>>,
}

pub struct PostgresSource {
    config: PostgresSourceConfig,
    /// Where every table schema the stream shows is registered before its changes are emitted.
    schemas: Arc<dyn SchemaRegistry>,
    recorder: Recorder,
    backfill_recorder: BackfillRecorder,
    /// Where backfills are read from; `None` runs no backfill manager.
    backfills: Option<(Arc<dyn BackfillStore>, BackfillConfig)>,
    /// Requested initial snapshots, created (once per key) at the start of every run. Needs
    /// `backfills`.
    initial_snapshots: Vec<InitialSnapshot>,
    /// The current run's [`ReaderLink`], once `run` has fenced.
    link: Mutex<Option<ReaderLink>>,
    /// The next backfill position, kept across runs: a later run on an emitter of the same epoch
    /// must not assign a position at or below one already appended (the log's dedupe drops it).
    backfill_positions: Arc<AtomicU64>,
    /// Set while a pipeline is streaming.
    readiness: ReadyFlag,
    /// `takeover_terminate` (distributed mode): terminate a stale walsender holding the slot.
    takeover: Option<TakeoverPolicy>,
}

/// What one run of the reader shares with the backfill manager. Created once per `run`, after the
/// start fence, and handed to every pipeline of that run, so the reconciler's windows, history and
/// frontier and the stream's schemas survive in-process pipeline restarts.
#[derive(Clone)]
pub(crate) struct ReaderLink {
    pub reconciler: Arc<Reconciler>,
    pub stream_schemas: Arc<StreamSchemas>,
    /// The schema each table was last seeded with, replaced on every (re-)seed.
    pub seeded: Arc<SeededSchemas>,
    /// Recovers the run's emitter after a failed chunk emit while the stream is idle.
    pub recovery: Arc<IdleRecovery>,
}

/// Clears the flag when dropped, on every exit path of `run_pipeline`.
struct ReadyGuard<'a>(&'a ReadyFlag);

impl Drop for ReadyGuard<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// What every pipeline of one `run` shares.
struct RunShared {
    emitter: Arc<dyn Emitter>,
    /// Emits the last pipeline left in flight, settled by the next one's first write.
    in_flight: Arc<InFlight>,
    link: ReaderLink,
}

impl PostgresSource {
    pub fn new(config: PostgresSourceConfig, schemas: Arc<dyn SchemaRegistry>) -> Self {
        let recorder = Recorder::noop(&config.source_id);
        let backfill_recorder = BackfillRecorder::noop(&config.source_id);
        Self {
            config,
            schemas,
            recorder,
            backfill_recorder,
            backfills: None,
            initial_snapshots: Vec::new(),
            link: Mutex::new(None),
            backfill_positions: Arc::default(),
            readiness: ReadyFlag::detached(),
            takeover: None,
        }
    }

    /// Distributed mode with `takeover_terminate`: before a pipeline starts, a walsender that has
    /// held the slot for `policy.terminate_after` of the wait, while the run's emitter
    /// [holds its lease](Emitter::holds_lease), is terminated with `pg_terminate_backend` on the
    /// source (logged at WARN with its pid, counted in `walle.cluster.lease.events`). Without it
    /// the reader waits for the slot as before.
    pub fn with_takeover(mut self, policy: TakeoverPolicy) -> Self {
        self.takeover = Some(policy);
        self
    }

    /// Run the backfill manager inside the reader: it picks up this source's backfills from
    /// `store` and paces them by `config`. Without it the reader runs no backfills.
    pub fn with_backfills(mut self, store: Arc<dyn BackfillStore>, config: BackfillConfig) -> Self {
        self.backfills = Some((store, config));
        self
    }

    /// Create backfills of every published table for each of `requests`, before the pipeline
    /// starts, the first time a request's key is seen (see [`BackfillStore::create_initial`]).
    /// Requires [`Self::with_backfills`]. A builder rather than a [`PostgresSourceConfig`] field:
    /// the config is plain data that stays constructible without a store.
    pub fn with_initial_snapshots(mut self, requests: Vec<InitialSnapshot>) -> Self {
        self.initial_snapshots = requests;
        self
    }

    /// The current run's reconciler and stream schemas; `None` until `run` has fenced.
    #[cfg_attr(
        not(any(test, feature = "testing")),
        expect(
            dead_code,
            reason = "`run` hands its link to the manager directly; only tests read it from outside"
        )
    )]
    pub(crate) fn reader_link(&self) -> Option<ReaderLink> {
        self.link
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Report whether the reader is streaming through `flag`: set while a pipeline runs and its
    /// replication slot is active with a consistent point (debounced, see [`SLOT_SAMPLES`]),
    /// cleared when the slot stops streaming (etl reconnecting) and when the pipeline ends for
    /// any reason (so it is false while an in-process restart re-seeds).
    pub fn with_readiness(mut self, flag: ReadyFlag) -> Self {
        self.readiness = flag;
        self
    }

    /// Record into `metrics` instead of the default no-op meter.
    pub fn with_metrics(mut self, metrics: SourceMetrics) -> Self {
        self.backfill_recorder =
            BackfillRecorder::new(metrics.backfill.clone(), &self.config.source_id);
        let cluster = self.recorder.cluster().clone();
        self.recorder = Recorder::new(metrics, &self.config.source_id).with_cluster(cluster);
        self
    }

    /// Record cluster events (`walsender_terminated`) into `metrics`; distributed mode only.
    pub fn with_cluster_metrics(mut self, metrics: ClusterMetrics) -> Self {
        self.recorder = self.recorder.with_cluster(metrics);
        self
    }

    /// The name of etl's apply-worker replication slot for this source's pipeline.
    pub fn slot_name(&self) -> String {
        seed::apply_slot_name_lossy(&self.config.pipeline_id)
    }

    pub(crate) fn pipeline_config(&self) -> Result<PipelineConfig, SourceError> {
        let c = &self.config;
        Ok(PipelineConfig {
            id: c.pipeline_id.clone(),
            publication_name: c.publication.clone(),
            pg_connection: pg_connection(&c.connection_url)?,
            store_pg_connection: Some(pg_connection(&c.system_db_url)?),
            replication_slot: Default::default(),
            batch: BatchConfig {
                max_fill_ms: c.batch_max_fill_ms,
                ..BatchConfig::default()
            },
            table_error_retry_delay_ms: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_DELAY_MS,
            table_error_retry_max_attempts: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS,
            max_table_sync_workers: PipelineConfig::DEFAULT_MAX_TABLE_SYNC_WORKERS,
            max_copy_connections_per_table: PipelineConfig::DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE,
            memory_refresh_interval_ms: PipelineConfig::DEFAULT_MEMORY_REFRESH_INTERVAL_MS,
            table_sync_monitor_refresh_interval_ms:
                PipelineConfig::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS,
            replication_lag_refresh_interval_ms:
                PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS,
            settle_durable_interval_ms: None,
            memory_backpressure: c.memory_backpressure.map(|m| MemoryBackpressureConfig {
                activate_threshold: m.pause_ratio,
                resume_threshold: m.resume_ratio,
            }),
            // Zero source-DB footprint: no initial copy, no source migrations.
            table_sync_copy: TableSyncCopyConfig::SkipAllTables,
            invalidated_slot_behavior: InvalidatedSlotBehavior::default(),
            run_source_migrations: false,
            drain_on_shutdown: PipelineConfig::DEFAULT_DRAIN_ON_SHUTDOWN,
            shutdown_drain_timeout_ms: PipelineConfig::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
        })
    }
}

/// Parse a `postgres://user:password@host:port/db[?sslmode=...&sslrootcert=...]` URL into etl's
/// connection config. Any other query parameter is rejected rather than silently ignored.
///
/// etl's connections either skip TLS or verify the server against the given roots only:
/// `sslmode` absent, `disable` or `prefer` → no TLS (etl cannot fall back opportunistically);
/// `require`, `verify-ca` or `verify-full` → TLS with full verification (hostname included)
/// against the PEM file `sslrootcert`, which is then mandatory.
pub(crate) fn pg_connection(url: &str) -> Result<PgConnectionConfig, SourceError> {
    let invalid = |why: &str| SourceError::Other(format!("invalid postgres url: {why}"));
    let parsed = url::Url::parse(url).map_err(|e| invalid(&e.to_string()))?;
    if !matches!(parsed.scheme(), "postgres" | "postgresql") {
        return Err(invalid("scheme must be postgres or postgresql"));
    }
    let decode = |s: &str| {
        percent_encoding::percent_decode_str(s)
            .decode_utf8()
            .map(|s| s.into_owned())
            .map_err(|e| invalid(&e.to_string()))
    };
    let name = decode(parsed.path().trim_start_matches('/'))?;
    if name.is_empty() {
        return Err(invalid("missing database name"));
    }
    Ok(PgConnectionConfig {
        host: parsed
            .host_str()
            .ok_or_else(|| invalid("missing host"))?
            .to_owned(),
        hostaddr: None,
        port: parsed.port().unwrap_or(5432),
        name,
        username: decode(parsed.username())?,
        password: parsed.password().map(decode).transpose()?.map(Into::into),
        tls: tls_config(&parsed)?,
        keepalive: TcpKeepaliveConfig::default(),
    })
}

/// The TLS settings of a source or system DB URL; see [`pg_connection`].
fn tls_config(url: &url::Url) -> Result<TlsConfig, SourceError> {
    let invalid = |why: String| SourceError::Other(format!("invalid postgres url: {why}"));
    let mut sslmode = None;
    let mut sslrootcert = None;
    for (name, value) in url.query_pairs() {
        match name.as_ref() {
            "sslmode" => sslmode = Some(value.into_owned()),
            "sslrootcert" => sslrootcert = Some(value.into_owned()),
            other => {
                return Err(invalid(format!(
                    "unsupported parameter {other:?} (supported: sslmode, sslrootcert)"
                )));
            }
        }
    }
    match sslmode.as_deref() {
        None | Some("disable" | "prefer") => Ok(TlsConfig::disabled()),
        Some(mode @ ("require" | "verify-ca" | "verify-full")) => {
            let path = sslrootcert.ok_or_else(|| {
                invalid(format!(
                    "sslmode={mode} needs sslrootcert=<PEM file of trusted root certificates>"
                ))
            })?;
            let trusted_root_certs = std::fs::read_to_string(&path)
                .map_err(|e| invalid(format!("reading sslrootcert {path:?}: {e}")))?;
            Ok(TlsConfig {
                trusted_root_certs,
                enabled: true,
            })
        }
        Some(other) => Err(invalid(format!(
            "unsupported sslmode {other:?} (supported: disable, prefer, require, verify-ca, \
             verify-full)"
        ))),
    }
}

fn etl_failure(err: etl::error::EtlError) -> SourceError {
    SourceError::Other(format!("etl pipeline: {err}"))
}

/// After a restart on a schema change, another schema change within this window ends `run`
/// with the error instead (the process exits and its supervisor restarts it), so a schema the
/// re-seed cannot fix does not loop.
const SCHEMA_RESTART_WINDOW: Duration = Duration::from_secs(60);

/// Whether the pipeline failed because a `RELATION` message named a column missing from the
/// stored schema: DDL on a published table that a re-seed picks up.
fn is_schema_change(err: &etl::error::EtlError) -> bool {
    err.kinds().contains(&ErrorKind::CorruptedTableSchema)
}

/// Whether a pipeline failure may be a start on a slot another walsender holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BusyHint {
    /// etl says the slot is in use.
    Busy,
    /// `InvalidState`, which is what Postgres' "replication slot is active for PID" (55006,
    /// object in use) becomes in etl: busy if the slot is held by a walsender right now.
    IfHeld,
    No,
}

fn slot_busy_hint(err: &EtlError) -> BusyHint {
    let kinds = err.kinds();
    if kinds.contains(&ErrorKind::ReplicationSlotInUse) {
        BusyHint::Busy
    } else if kinds.contains(&ErrorKind::InvalidState) {
        BusyHint::IfHeld
    } else {
        BusyHint::No
    }
}

/// [`slot_busy_hint`] for a pipeline that failed: `No` once its slot streamed in this run (the
/// failure is not a start on a busy slot, whatever the slot looks like now: our own walsender may
/// still hold it), and `IfHeld` only in distributed mode (`leased`), where the slot is read;
/// single mode reads nothing more on its failure path.
fn busy_check(err: &EtlError, streamed: bool, leased: bool) -> BusyHint {
    match slot_busy_hint(err) {
        _ if streamed => BusyHint::No,
        BusyHint::IfHeld if !leased => BusyHint::No,
        hint => hint,
    }
}

/// Whether a schema-change failure now restarts the pipeline in-process, given when the previous
/// such restart happened.
fn restart_allowed(previous: Option<Instant>, now: Instant) -> bool {
    previous.is_none_or(|at| now.duration_since(at) >= SCHEMA_RESTART_WINDOW)
}

/// Whether the re-seed after a schema-change failure can let the stream pass where it failed: it
/// must seed other schemas than the failed pipeline decoded with. The same schemas fail the same
/// `RELATION` message again.
fn reseed_changes_schemas(failed_with: &[TableSchema], reseeded: &[TableSchema]) -> bool {
    fn by_table(schemas: &[TableSchema]) -> Vec<&TableSchema> {
        let mut sorted: Vec<&TableSchema> = schemas.iter().collect();
        sorted.sort_by_key(|s| s.id);
        sorted
    }
    by_table(failed_with) != by_table(reseeded)
}

/// The columns a schema-change failure names as unknown, as etl lists them (a long list is
/// shortened), if its detail says.
fn unknown_columns(err: &EtlError) -> Option<String> {
    if let Some(errors) = err.errors() {
        return errors.iter().find_map(unknown_columns);
    }
    if err.kind() != ErrorKind::CorruptedTableSchema {
        return None;
    }
    let (_, rest) = err.detail()?.split_once("Unknown columns: ")?;
    let (columns, _) = rest.split_once(". This may")?;
    Some(columns.to_owned())
}

/// The error that ends `run` when a re-seed cannot fix a schema-change failure.
fn unreconstructable_schema(err: &EtlError, slot: &str) -> SourceError {
    let columns = unknown_columns(err).map_or_else(
        || "columns".to_owned(),
        |columns| format!("columns ({columns})"),
    );
    SourceError::Other(format!(
        "the replication stream shows {columns} of a published table that neither its registered \
         schema versions nor its current catalog have (several DDL statements on the table while \
         changes from before them were unacknowledged), so the reader cannot reconstruct the \
         column set those changes were written with. Restarting does not help, nor does \
         `walle schemas forget`. To recover, drop the replication slot {slot:?} and start over; \
         the changes still in the slot are lost. See \"Known limitations\", DDL on a published \
         table: https://walle-io.github.io/walle/limitations/#ddl-on-a-published-table. etl pipeline: {err}"
    ))
}

/// How often [`track_slot`] looks at the source.
const SLOT_POLL: Duration = Duration::from_millis(200);
/// Upper bound for one connection attempt or query of [`track_slot`].
const SLOT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Consecutive samples that must agree before [`track_slot`] changes the flag.
///
/// Clearing: one failed or slow monitor query does not clear readiness; a real outage does within
/// about two polls, as etl's apply worker waits its retry delay (10 s by default) before
/// reconnecting and nothing streams meanwhile. Setting: a backstop for [`SLOT_STREAMING`] when
/// the walsender's command is not visible (see there).
const SLOT_SAMPLES: u8 = 2;

/// Debounces slot samples into a readiness value: it changes only after [`SLOT_SAMPLES`]
/// consecutive samples disagree with it.
#[derive(Debug, Default)]
struct SlotHysteresis {
    ready: bool,
    disagreeing: u8,
}

impl SlotHysteresis {
    /// Record one sample (`true`: streaming); returns the readiness after it.
    fn observe(&mut self, streaming: bool) -> bool {
        if streaming == self.ready {
            self.disagreeing = 0;
        } else {
            self.disagreeing += 1;
            if self.disagreeing >= SLOT_SAMPLES {
                self.ready = streaming;
                self.disagreeing = 0;
            }
        }
        self.ready
    }
}

/// One sample of [`track_slot`]: the slot exists with a consistent point (`confirmed_flush_lsn`
/// set) and a walsender attached (`active`) that is not still creating it.
///
/// The walsender that runs `CREATE_REPLICATION_SLOT` holds the slot, with its consistent point
/// set, until the command returns, then releases it until etl's `START_REPLICATION` on the same
/// connection: milliseconds unloaded, tens to hundreds under load, so no poll interval rules it
/// out. Its `pg_stat_activity.query` is the command it runs, visible to the same role (the reader
/// polls as etl's user) or `pg_read_all_stats`. When it is not visible (another role, or
/// `track_activities` off) the query is `<insufficient privilege>` or empty, and only
/// [`SLOT_SAMPLES`] guards that moment.
const SLOT_STREAMING: &str = "select exists(select 1 from pg_replication_slots s \
     left join pg_stat_activity a on a.pid = s.active_pid \
     where s.slot_name = $1 and s.active and s.confirmed_flush_lsn is not null \
     and coalesce(a.query, '') not ilike 'create\\_replication\\_slot%')";

/// Whether `slot` is streaming, per [`SLOT_STREAMING`]. Opens `conn` when unset; drops it after an error, which counts
/// as not streaming.
async fn sample_slot(conn: &mut Option<PgConnection>, connection_url: &str, slot: &str) -> bool {
    if conn.is_none() {
        match tokio::time::timeout(SLOT_CONNECT_TIMEOUT, PgConnection::connect(connection_url))
            .await
        {
            Ok(Ok(c)) => *conn = Some(c),
            Ok(Err(error)) => {
                tracing::debug!(%error, slot, "slot poll cannot connect");
                return false;
            }
            Err(_) => {
                tracing::debug!(slot, "slot poll connect timed out");
                return false;
            }
        }
    }
    let Some(c) = conn.as_mut() else {
        return false;
    };
    let streaming = tokio::time::timeout(
        SLOT_CONNECT_TIMEOUT,
        sqlx::query_scalar::<_, bool>(SLOT_STREAMING)
            .bind(slot)
            .fetch_one(&mut *c),
    )
    .await;
    match streaming {
        Ok(Ok(streaming)) => streaming,
        Ok(Err(error)) => {
            tracing::debug!(%error, slot, "slot poll failed");
            *conn = None;
            false
        }
        Err(_) => {
            tracing::debug!(slot, "slot poll timed out");
            *conn = None;
            false
        }
    }
}

/// How long [`slot_released`] waits for another walsender to let go of the slot.
///
/// After an in-process restart the previous pipeline's walsender holds the slot until it notices
/// its client is gone (milliseconds, longer under load); after a process restart, one whose client
/// vanished without closing holds it until the server's `wal_sender_timeout` (60 s by default).
/// etl fails a start on a slot in use without retrying, which would end the run.
const SLOT_RELEASE_WAIT: Duration = Duration::from_secs(60);

/// `sources[].takeover_terminate` (D6), distributed mode only: a reader leader that finds its
/// slot held by another walsender for `terminate_after` (the cluster's `lease_ttl`) while it holds
/// the lease terminates that walsender (`pg_terminate_backend`) instead of waiting for the
/// server's `wal_sender_timeout`. The holder is a stale leader cut off from the system DB: its
/// appends are already fenced at the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TakeoverPolicy {
    pub terminate_after: Duration,
}

/// Terminates the walsender `$2` if it still holds slot `$1`; returns whether it signalled one.
const TERMINATE_WALSENDER: &str = "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
     WHERE slot_name = $1 AND active_pid = $2";

/// What the slot wait does after one sample of the slot's walsender.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotStep {
    /// No walsender holds the slot: start.
    Released,
    /// Another walsender holds it: poll again.
    Wait,
    /// Terminate this walsender (the one observed holding the slot), then poll again.
    Terminate(i32),
}

/// The takeover decision of the slot wait: when a walsender has held the slot, under one pid,
/// for [`TakeoverPolicy::terminate_after`] of polls made while this process held the lease.
#[derive(Debug, Default)]
struct Takeover {
    /// The pid seen holding the slot, and since when (while holding the lease).
    observed: Option<(i32, tokio::time::Instant)>,
}

impl Takeover {
    /// One sample: `active_pid` holds the slot (`None`: nobody); `lease` is the run's lease right
    /// now ([`Emitter::holds_lease`]): only `Some(true)` (a valid guard) counts, so without a
    /// guard (single mode) nothing is ever terminated.
    fn step(
        &mut self,
        policy: Option<&TakeoverPolicy>,
        now: tokio::time::Instant,
        active_pid: Option<i32>,
        lease: Option<bool>,
    ) -> SlotStep {
        let holding = lease == Some(true);
        let Some(pid) = active_pid else {
            self.observed = None;
            return SlotStep::Released;
        };
        let Some(policy) = policy.filter(|_| holding) else {
            // Only time spent holding the lease counts.
            self.observed = None;
            return SlotStep::Wait;
        };
        let since = match self.observed {
            Some((observed, since)) if observed == pid => since,
            _ => {
                self.observed = Some((pid, now));
                now
            }
        };
        if now.duration_since(since) >= policy.terminate_after {
            // A walsender that takes the slot next (after this one is gone) waits a full period.
            self.observed = None;
            SlotStep::Terminate(pid)
        } else {
            SlotStep::Wait
        }
    }
}

/// Margin over [`TakeoverPolicy::terminate_after`] in [`release_wait`]: polls, the terminate
/// statement and the walsender's exit.
const TAKEOVER_MARGIN: Duration = Duration::from_secs(5);

/// How long [`slot_released`] waits: [`SLOT_RELEASE_WAIT`], or with a takeover policy at least
/// `terminate_after` plus [`TAKEOVER_MARGIN`], so one wait always reaches the termination
/// whatever `lease_ttl` is (each wait starts its observation afresh).
fn release_wait(takeover: Option<&TakeoverPolicy>) -> Duration {
    takeover.map_or(SLOT_RELEASE_WAIT, |policy| {
        SLOT_RELEASE_WAIT.max(policy.terminate_after + TAKEOVER_MARGIN)
    })
}

/// Resolve once `slot` has no walsender attached (or does not exist yet), or after
/// [`release_wait`] with a warning: then etl's start fails as before, naming the holder.
///
/// With a [`TakeoverPolicy`], a walsender that held the slot for its `terminate_after` while
/// `lease()` stayed `Some(true)` (a guard, valid: never in single mode) is terminated (only that pid, see [`Takeover`]) and the wait goes on.
async fn slot_released(
    connection_url: &str,
    slot: &str,
    takeover: Option<&TakeoverPolicy>,
    lease: &(dyn Fn() -> Option<bool> + Sync),
    recorder: &Recorder,
) {
    let wait = release_wait(takeover);
    let deadline = tokio::time::Instant::now() + wait;
    let mut conn: Option<PgConnection> = None;
    let mut waited = false;
    let mut decision = Takeover::default();
    loop {
        if conn.is_none() {
            match tokio::time::timeout(SLOT_CONNECT_TIMEOUT, PgConnection::connect(connection_url))
                .await
            {
                Ok(Ok(c)) => conn = Some(c),
                Ok(Err(error)) => tracing::debug!(%error, slot, "slot poll cannot connect"),
                Err(_) => tracing::debug!(slot, "slot poll connect timed out"),
            }
        }
        if let Some(c) = conn.as_mut() {
            let held = tokio::time::timeout(
                SLOT_CONNECT_TIMEOUT,
                sqlx::query_scalar::<_, Option<i32>>(
                    "select max(active_pid) from pg_replication_slots \
                     where slot_name = $1 and active",
                )
                .bind(slot)
                .fetch_one(&mut *c),
            )
            .await;
            let held = held.map(|r| {
                r.map(|pid| {
                    let step = decision.step(takeover, tokio::time::Instant::now(), pid, lease());
                    (pid, step)
                })
            });
            match held {
                Ok(Ok((_, SlotStep::Released))) => {
                    if waited {
                        tracing::info!(slot, "replication slot released");
                    }
                    if let Some(c) = conn.take() {
                        let _ = c.close().await;
                    }
                    return;
                }
                Ok(Ok((_, SlotStep::Terminate(pid)))) => {
                    terminate_walsender(c, slot, pid, recorder).await;
                }
                Ok(Ok((Some(pid), SlotStep::Wait))) if !waited => {
                    tracing::info!(
                        slot,
                        pid,
                        "replication slot in use; waiting for its release"
                    );
                    waited = true;
                }
                Ok(Ok((_, SlotStep::Wait))) => {}
                Ok(Err(error)) => {
                    tracing::debug!(%error, slot, "slot poll failed");
                    conn = None;
                }
                Err(_) => {
                    tracing::debug!(slot, "slot poll timed out");
                    conn = None;
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            tracing::warn!(
                slot,
                ?wait,
                "replication slot still in use; starting anyway"
            );
            return;
        }
        tokio::time::sleep(SLOT_POLL).await;
    }
}

/// Terminate walsender `pid` if it still holds `slot` ([`TERMINATE_WALSENDER`], on the source).
async fn terminate_walsender(conn: &mut PgConnection, slot: &str, pid: i32, recorder: &Recorder) {
    let terminated = tokio::time::timeout(
        SLOT_CONNECT_TIMEOUT,
        sqlx::query_scalar::<_, bool>(TERMINATE_WALSENDER)
            .bind(slot)
            .bind(pid)
            .fetch_optional(&mut *conn),
    )
    .await;
    match terminated {
        Ok(Ok(Some(true))) => {
            tracing::warn!(
                slot,
                pid,
                "terminated the walsender holding the replication slot (takeover_terminate): \
                 it outlived its reader's lease"
            );
            recorder.walsender_terminated();
        }
        // It let go meanwhile; the next poll sees the slot free.
        Ok(Ok(None)) => {}
        Ok(Ok(Some(false))) => {
            tracing::warn!(
                slot,
                pid,
                "pg_terminate_backend did not signal the walsender"
            );
        }
        Ok(Err(error)) => {
            tracing::warn!(%error, slot, pid, "terminating the walsender failed");
        }
        Err(_) => tracing::warn!(slot, pid, "terminating the walsender timed out"),
    }
}

/// Whether a walsender holds `slot` right now; `false` when that cannot be read.
async fn slot_held(connection_url: &str, slot: &str) -> bool {
    let query = async {
        let mut conn = PgConnection::connect(connection_url).await?;
        let held = sqlx::query_scalar::<_, bool>(
            "select exists(select 1 from pg_replication_slots where slot_name = $1 and active)",
        )
        .bind(slot)
        .fetch_one(&mut conn)
        .await;
        let _ = conn.close().await;
        held
    };
    matches!(
        tokio::time::timeout(SLOT_CONNECT_TIMEOUT * 2, query).await,
        Ok(Ok(true))
    )
}

/// Keep `flag` following whether `slot` is streaming, debounced by [`SlotHysteresis`]. Reads
/// `pg_replication_slots` only, over one connection (reopened after an error); never returns, so
/// the caller races it with the pipeline. A change committed before the slot has its consistent
/// point is never streamed, and while no walsender is attached (etl reconnecting in-process
/// after an error) nothing streams, so the flag is down in both.
async fn track_slot(
    connection_url: &str,
    slot: &str,
    flag: &ReadyFlag,
    streamed: &AtomicBool,
) -> Infallible {
    let mut conn: Option<PgConnection> = None;
    let mut hysteresis = SlotHysteresis::default();
    loop {
        let streaming = sample_slot(&mut conn, connection_url, slot).await;
        let ready = hysteresis.observe(streaming);
        if ready {
            streamed.store(true, Ordering::Relaxed);
        }
        if ready != flag.is_ready() {
            match ready {
                true => tracing::info!(slot, "replication slot streaming: reader ready"),
                false => tracing::warn!(slot, "replication slot not streaming: reader not ready"),
            }
            flag.set(ready);
        }
        tokio::time::sleep(SLOT_POLL).await;
    }
}

impl PostgresSource {
    /// Seed etl's store for one pipeline.
    async fn seed(
        &self,
        config: &PipelineConfig,
    ) -> Result<(SeededStore<PostgresStore>, seed::Seeded), SourceError> {
        let store = PostgresStore::new(config.id.clone(), config.store_pg_connection().clone())
            .await
            .map_err(etl_failure)?;
        let store = SeededStore::new(store);
        // etl would otherwise read table schemas through helper functions in the source DB.
        let seeded = seed::seed_store(
            &store,
            &self.config.connection_url,
            &self.config.publication,
            &self.config.pipeline_id,
            self.schemas.as_ref(),
            &self.config.source_id,
        )
        .await
        .map_err(|e| SourceError::Other(format!("seeding etl state: {e}")))?;
        tracing::debug!(
            source = %self.config.source_id,
            readied = seeded.readied.len(),
            "seeded etl state"
        );
        Ok((store, seeded))
    }

    /// Run one pipeline on a seeded store until it ends or `shutdown` fires.
    async fn run_pipeline(
        &self,
        config: PipelineConfig,
        store: SeededStore<PostgresStore>,
        text_fallback: HashMap<TableId, BTreeSet<String>>,
        run: &RunShared,
        shutdown: &CancellationToken,
        streamed: &AtomicBool,
    ) -> etl::error::EtlResult<()> {
        // The last pipeline may have left emits in flight, or failed ones; this one replays from
        // etl's last durable checkpoint, so its first write waits for them and resets the emitter.
        run.in_flight.require_reset();
        // A fresh destination per pipeline: its registration cache is keyed by etl's snapshot id,
        // which stays the initial one while the seeded schema changes between pipelines.
        let destination = WalleDestination::new(
            self.config.source_id.clone(),
            Arc::clone(&run.emitter),
            Arc::clone(&self.schemas),
        )
        .with_text_fallback(text_fallback)
        .with_recorder(self.recorder.clone())
        .with_in_flight(Arc::clone(&run.in_flight))
        .with_max_in_flight(self.config.max_in_flight)
        .with_drain_timeout(Duration::from_millis(config.shutdown_drain_timeout_ms))
        .with_reconciler(Arc::clone(&run.link.reconciler))
        .with_stream_schemas(Arc::clone(&run.link.stream_schemas));
        // etl does not retry a start on a slot another walsender holds (the last pipeline's, until
        // it notices its client is gone), so wait for its release first.
        let slot = self.slot_name();
        let emitter = Arc::clone(&run.emitter);
        let lease = move || emitter.holds_lease();
        tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            () = slot_released(
                &self.config.connection_url,
                &slot,
                self.takeover.as_ref(),
                &lease,
                &self.recorder,
            ) => {}
        }
        let mut pipeline = Pipeline::new(config, store, destination);
        pipeline.start().await?;

        // `wait` owns the pipeline's tasks once polled and aborts them if dropped, so keep the
        // one future alive across a shutdown request.
        let wait = pipeline.wait();
        tokio::pin!(wait);
        // `start` only spawns the apply worker, which creates the slot afterwards, and etl
        // reconnects that worker in-process after an error, so readiness follows the slot for
        // the pipeline's whole life rather than being set once.
        let _ready = ReadyGuard(&self.readiness);
        tokio::select! {
            result = &mut wait => result,
            () = shutdown.cancelled() => {
                pipeline.shutdown();
                wait.await
            }
            never = track_slot(&self.config.connection_url, &slot, &self.readiness, streamed) => match never {},
        }
    }
}

#[async_trait]
impl Source for PostgresSource {
    fn kind(&self) -> &'static str {
        "postgres"
    }

    async fn run(
        &self,
        emitter: Arc<dyn Emitter>,
        shutdown: CancellationToken,
    ) -> Result<(), SourceError> {
        // Before any pipeline starts: record this process's epoch for its own writer and for
        // `backfill:<source>`. A previous process's appends as either commit before this or are
        // fenced, so none lands after this process's first change on a partition.
        let backfill_writer = format!("backfill:{}", self.config.source_id);
        emitter.fence(&[&backfill_writer]).await?;
        let in_flight: Arc<InFlight> = Arc::default();
        let reconciler = Arc::new(Reconciler::with_counter(
            self.config.source_id.clone(),
            Arc::clone(&emitter),
            Arc::clone(&self.backfill_positions),
        ));
        let link = ReaderLink {
            recovery: Arc::new(IdleRecovery::new(
                Arc::clone(&in_flight),
                Arc::clone(&emitter),
                Arc::clone(&reconciler),
            )),
            reconciler,
            stream_schemas: Arc::default(),
            seeded: Arc::default(),
        };
        *self.link.lock().unwrap_or_else(PoisonError::into_inner) = Some(link.clone());
        self.create_initial_snapshots().await?;
        let manager = match &self.backfills {
            Some((store, config)) => {
                let manager = Manager::new(ManagerParts {
                    source_id: self.config.source_id.clone(),
                    publication: self.config.publication.clone(),
                    slot: self.slot_name(),
                    store: Arc::clone(store),
                    db: Arc::new(PgSourceDb {
                        config: pg_connection(&self.config.connection_url)?,
                    }),
                    reconciler: Arc::clone(&link.reconciler),
                    recovery: Arc::clone(&link.recovery),
                    stream_schemas: Arc::clone(&link.stream_schemas),
                    seeded: Arc::clone(&link.seeded),
                    registry: Arc::clone(&self.schemas),
                    config: config.clone(),
                    recorder: self.backfill_recorder.clone(),
                });
                let stop = shutdown.child_token();
                Some((stop.clone(), tokio::spawn(manager.run(stop))))
            }
            None => None,
        };
        let run = RunShared {
            emitter,
            in_flight,
            link,
        };
        let result = self.run_pipelines(&run, &shutdown).await;
        // The manager stops with the run; a chunk it dispatched is awaited by the destination's
        // shutdown, and its windows die with the run's reconciler.
        if let Some((stop, task)) = manager {
            stop.cancel();
            if let Err(e) = task.await {
                tracing::warn!(source = %self.config.source_id, error = %e, "backfill manager panicked");
            }
        }
        result
    }
}

/// The `(schema, table)`s an initial snapshot backfills (those with a primary key or a replica
/// identity index, whose changes carry a key), and the names (`schema.table`) of the published
/// tables it skips: those whose changes carry no key (including those whose publication column
/// list leaves out their replica identity), and those with neither (only an operator's declared
/// key can backfill one).
fn initial_snapshot_tables(
    published: Vec<seed::PublishedTable>,
) -> (Vec<(String, String)>, Vec<String>) {
    let (tables, skipped): (Vec<_>, Vec<_>) = published.into_iter().partition(|p| {
        resolve_key(&p.table, &p.indexes, None).is_ok_and(|key| {
            check_identity_published(&p.table, &p.indexes, &key, &p.published).is_ok()
        })
    });
    (
        tables
            .into_iter()
            .map(|p| (p.table.schema_name, p.table.table_name))
            .collect(),
        skipped
            .into_iter()
            .map(|p| format!("{}.{}", p.table.schema_name, p.table.table_name))
            .collect(),
    )
}

impl PostgresSource {
    /// Create the requested initial snapshots with the publication's current tables that have a
    /// primary key or a replica identity index. A key that
    /// already has its marker creates nothing, and is not retried. A failure ends the run (the
    /// supervisor restarts it); nothing was committed then, as the marker and the backfills are
    /// created in one transaction.
    async fn create_initial_snapshots(&self) -> Result<(), SourceError> {
        if self.initial_snapshots.is_empty() {
            return Ok(());
        }
        let Some((store, _)) = &self.backfills else {
            return Err(SourceError::Other(
                "initial snapshots are requested but the source has no backfill store".into(),
            ));
        };
        let published = seed::read_publication_tables_with_indexes(
            &self.config.connection_url,
            &self.config.publication,
        )
        .await
        .map_err(|e| SourceError::Other(format!("reading the published tables: {e}")))?;
        let (tables, skipped) = initial_snapshot_tables(published);
        if !skipped.is_empty() {
            tracing::warn!(
                source = %self.config.source_id,
                tables = %skipped.join(", "),
                "initial snapshot skips published tables it cannot backfill: tables whose changes \
                 carry no key (REPLICA IDENTITY NOTHING, or DEFAULT without a primary key; set a \
                 replica identity with ALTER TABLE, walle never alters the source), tables whose \
                 publication column list leaves out their replica identity columns (add them to \
                 the column list or change REPLICA IDENTITY), and tables \
                 without a primary key or replica identity index (backfill them with walle \
                 backfill start --key)"
            );
        }
        for request in &self.initial_snapshots {
            let created = store
                .create_initial(
                    &self.config.source_id,
                    &request.key,
                    request.pipelines.clone(),
                    tables.clone(),
                )
                .await
                .map_err(|e| {
                    SourceError::Other(format!("creating initial snapshot {:?}: {e}", request.key))
                })?;
            tracing::info!(
                source = %self.config.source_id,
                key = %request.key,
                backfills = created.len(),
                "initial snapshot requested"
            );
        }
        Ok(())
    }

    /// The error a pipeline failure ends `run` with: [`SourceError::SlotBusy`] when the pipeline
    /// could not start because another walsender holds the slot (same message as `Other`). See
    /// [`busy_check`]: only a pipeline that never streamed, and the slot read only in distributed
    /// mode (`leased`), so single mode's failure path is unchanged.
    async fn pipeline_failure(
        &self,
        err: EtlError,
        shutdown: &CancellationToken,
        streamed: bool,
        leased: bool,
    ) -> SourceError {
        let busy = !shutdown.is_cancelled()
            && match busy_check(&err, streamed, leased) {
                BusyHint::Busy => true,
                BusyHint::IfHeld => slot_held(&self.config.connection_url, &self.slot_name()).await,
                BusyHint::No => false,
            };
        match etl_failure(err) {
            SourceError::Other(message) if busy => SourceError::SlotBusy(message),
            other => other,
        }
    }

    /// Runs pipelines until one ends for good: in-process restarts on schema changes.
    async fn run_pipelines(
        &self,
        run: &RunShared,
        shutdown: &CancellationToken,
    ) -> Result<(), SourceError> {
        let mut last_restart = None;
        // The schemas the last pipeline decoded with, and its schema-change failure.
        let mut failed: Option<(Vec<TableSchema>, EtlError)> = None;
        loop {
            let config = self.pipeline_config()?;
            let (store, seeded) = self.seed(&config).await?;
            if let Some((failed_with, err)) = failed.take()
                && !reseed_changes_schemas(&failed_with, &seeded.schemas)
            {
                return Err(unreconstructable_schema(&err, &self.slot_name()));
            }
            let schemas = seeded.schemas;
            run.link.seeded.replace(&schemas);
            // Whether this pipeline's slot ever streamed: a failure after that is not a busy start.
            let streamed = AtomicBool::new(false);
            let result = self
                .run_pipeline(
                    config,
                    store,
                    seeded.text_fallback,
                    run,
                    shutdown,
                    &streamed,
                )
                .await;
            let streamed = streamed.load(Ordering::Relaxed);
            let err = match result {
                Ok(()) => return Ok(()),
                Err(err) => err,
            };
            let now = Instant::now();
            if shutdown.is_cancelled()
                || !is_schema_change(&err)
                || !restart_allowed(last_restart, now)
            {
                let leased = run.emitter.holds_lease().is_some();
                return Err(self.pipeline_failure(err, shutdown, streamed, leased).await);
            }
            tracing::warn!(
                source = %self.config.source_id,
                error = %err,
                "schema changed on a published table; re-seeding"
            );
            last_restart = Some(now);
            self.recorder.restart_for_schema_change();
            failed = Some((schemas, err));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backfill::key::CatalogIndex;

    #[test]
    fn slot_hysteresis_needs_two_agreeing_samples() {
        let mut h = SlotHysteresis::default();
        // One streaming sample is not enough (a backstop for the creating walsender's last
        // moment holding the slot); nor is one that a release interrupts.
        assert!(!h.observe(true));
        assert!(!h.observe(false));
        assert!(!h.observe(true));
        assert!(h.observe(true));
        // One missed sample (a failed poll, a millisecond release) keeps it ready.
        assert!(h.observe(false));
        assert!(h.observe(true));
        assert!(h.observe(false));
        // Two in a row (etl waiting to reconnect) clear it, and two streaming set it again.
        assert!(!h.observe(false));
        assert!(!h.observe(true));
        assert!(h.observe(true));
    }

    const AFTER: Duration = Duration::from_secs(10);
    const POLICY: TakeoverPolicy = TakeoverPolicy {
        terminate_after: AFTER,
    };

    #[test]
    fn takeover_terminates_only_after_terminate_after() {
        let t0 = tokio::time::Instant::now();
        let mut t = Takeover::default();
        assert_eq!(
            t.step(Some(&POLICY), t0, Some(7), Some(true)),
            SlotStep::Wait
        );
        let almost = t0 + AFTER - Duration::from_millis(1);
        assert_eq!(
            t.step(Some(&POLICY), almost, Some(7), Some(true)),
            SlotStep::Wait
        );
        assert_eq!(
            t.step(Some(&POLICY), t0 + AFTER, Some(7), Some(true)),
            SlotStep::Terminate(7)
        );
        // The next holder (the stale leader grabbing the slot again) waits a full period.
        let t1 = t0 + AFTER + Duration::from_millis(200);
        assert_eq!(
            t.step(Some(&POLICY), t1, Some(7), Some(true)),
            SlotStep::Wait
        );
        assert_eq!(
            t.step(Some(&POLICY), t1 + AFTER, Some(7), Some(true)),
            SlotStep::Terminate(7)
        );
        assert_eq!(
            t.step(Some(&POLICY), t1 + AFTER, None, Some(true)),
            SlotStep::Released
        );
    }

    #[test]
    fn takeover_terminates_only_the_observed_pid() {
        let t0 = tokio::time::Instant::now();
        let mut t = Takeover::default();
        assert_eq!(
            t.step(Some(&POLICY), t0, Some(7), Some(true)),
            SlotStep::Wait
        );
        // Another walsender took the slot: its own period starts now, and only it is named.
        let t1 = t0 + AFTER;
        assert_eq!(
            t.step(Some(&POLICY), t1, Some(8), Some(true)),
            SlotStep::Wait
        );
        assert_eq!(
            t.step(Some(&POLICY), t1 + AFTER, Some(8), Some(true)),
            SlotStep::Terminate(8)
        );
    }

    #[test]
    fn takeover_terminates_only_while_holding_the_lease() {
        let t0 = tokio::time::Instant::now();
        let mut t = Takeover::default();
        assert_eq!(
            t.step(Some(&POLICY), t0, Some(7), Some(false)),
            SlotStep::Wait
        );
        assert_eq!(
            t.step(Some(&POLICY), t0 + AFTER * 3, Some(7), Some(false)),
            SlotStep::Wait
        );
        // Time without the lease does not count.
        let t1 = t0 + AFTER * 3;
        assert_eq!(
            t.step(Some(&POLICY), t1, Some(7), Some(true)),
            SlotStep::Wait
        );
        assert_eq!(
            t.step(Some(&POLICY), t1 + AFTER / 2, Some(7), Some(false)),
            SlotStep::Wait
        );
        assert_eq!(
            t.step(Some(&POLICY), t1 + AFTER, Some(7), Some(true)),
            SlotStep::Wait
        );
        assert_eq!(
            t.step(Some(&POLICY), t1 + AFTER * 2, Some(7), Some(true)),
            SlotStep::Terminate(7)
        );
    }

    #[test]
    fn without_a_takeover_policy_the_wait_never_terminates() {
        let t0 = tokio::time::Instant::now();
        let mut t = Takeover::default();
        for n in 0..10 {
            assert_eq!(
                t.step(None, t0 + AFTER * n, Some(7), Some(true)),
                SlotStep::Wait
            );
        }
        assert_eq!(t.step(None, t0, None, Some(true)), SlotStep::Released);
    }

    /// Fix round 1: with `lease_ttl` (= `terminate_after`) beyond the 60 s wait, one wait still
    /// reaches the termination: polled every `SLOT_POLL` from the wait's start, the decision
    /// terminates before the wait's deadline.
    #[test]
    fn takeover_beyond_sixty_seconds_terminates_within_one_wait() {
        let long = TakeoverPolicy {
            terminate_after: Duration::from_secs(90),
        };
        let wait = release_wait(Some(&long));
        assert!(
            wait >= Duration::from_secs(90) + TAKEOVER_MARGIN,
            "{wait:?}"
        );
        assert_eq!(release_wait(Some(&POLICY)), SLOT_RELEASE_WAIT);
        assert_eq!(release_wait(None), SLOT_RELEASE_WAIT);
        let t0 = tokio::time::Instant::now();
        let mut t = Takeover::default();
        let mut at = Duration::ZERO;
        let terminated = loop {
            assert!(at < wait, "no termination within the wait");
            if let SlotStep::Terminate(7) = t.step(Some(&long), t0 + at, Some(7), Some(true)) {
                break at;
            }
            at += SLOT_POLL;
        };
        assert!(terminated >= Duration::from_secs(90) && terminated < wait);
    }

    /// M1: without a guard (single mode) the slot wait never terminates, whatever the policy.
    #[test]
    fn takeover_never_terminates_without_a_lease() {
        let t0 = tokio::time::Instant::now();
        let mut t = Takeover::default();
        for n in 0..10 {
            assert_eq!(
                t.step(Some(&POLICY), t0 + AFTER * n, Some(7), None),
                SlotStep::Wait
            );
        }
    }

    /// Fix round 1: a failure after the slot streamed is never a busy start, and the slot is read
    /// (`IfHeld`) only in distributed mode.
    #[test]
    fn busy_check_needs_a_pipeline_that_never_streamed() {
        use etl::etl_error;
        let in_use = etl_error!(ErrorKind::ReplicationSlotInUse, "temporary slot in use");
        let invalid = etl_error!(ErrorKind::InvalidState, "PostgreSQL object in use");
        let other = etl_error!(ErrorKind::SourceSchemaError, "other");
        assert_eq!(busy_check(&in_use, false, true), BusyHint::Busy);
        assert_eq!(busy_check(&in_use, true, true), BusyHint::No);
        assert_eq!(busy_check(&invalid, false, true), BusyHint::IfHeld);
        assert_eq!(busy_check(&invalid, true, true), BusyHint::No);
        // Single mode: no extra read on the failure path.
        assert_eq!(busy_check(&invalid, false, false), BusyHint::No);
        assert_eq!(busy_check(&in_use, false, false), BusyHint::Busy);
        assert_eq!(busy_check(&other, false, true), BusyHint::No);
    }

    #[test]
    fn slot_in_use_failures_are_slot_busy_candidates() {
        use etl::etl_error;
        let in_use = etl_error!(ErrorKind::ReplicationSlotInUse, "temporary slot in use");
        assert_eq!(slot_busy_hint(&in_use), BusyHint::Busy);
        // 55006 (object in use) maps to InvalidState: busy only if the slot is held right now.
        let invalid = etl_error!(ErrorKind::InvalidState, "PostgreSQL object in use");
        assert_eq!(slot_busy_hint(&invalid), BusyHint::IfHeld);
        let many: EtlError = vec![
            etl_error!(ErrorKind::SourceSchemaError, "other"),
            etl_error!(ErrorKind::InvalidState, "PostgreSQL object in use"),
        ]
        .into();
        assert_eq!(slot_busy_hint(&many), BusyHint::IfHeld);
        let other = etl_error!(ErrorKind::SourceSchemaError, "other");
        assert_eq!(slot_busy_hint(&other), BusyHint::No);
    }

    fn config() -> PostgresSourceConfig {
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: "postgres://u:p@localhost:5432/src".into(),
            publication: "pub".into(),
            system_db_url: "postgres://u:p@localhost:5432/sys".into(),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            max_in_flight: PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
            memory_backpressure: None,
        }
    }

    fn source(config: PostgresSourceConfig) -> PostgresSource {
        PostgresSource::new(
            config,
            Arc::new(walle_testkit::MemorySchemaRegistry::default()),
        )
    }

    #[test]
    fn schema_change_restarts_unless_one_happened_within_the_window() {
        let now = Instant::now();
        assert!(restart_allowed(None, now));
        assert!(restart_allowed(Some(now), now + SCHEMA_RESTART_WINDOW));
        assert!(!restart_allowed(
            Some(now),
            now + SCHEMA_RESTART_WINDOW - Duration::from_millis(1)
        ));
    }

    #[test]
    fn only_corrupted_table_schema_is_a_schema_change() {
        use etl::etl_error;
        assert!(is_schema_change(&etl_error!(
            ErrorKind::CorruptedTableSchema,
            "unknown columns"
        )));
        assert!(!is_schema_change(&etl_error!(
            ErrorKind::SourceSchemaError,
            "other"
        )));
        let many: etl::error::EtlError = vec![
            etl_error!(ErrorKind::SourceSchemaError, "other"),
            etl_error!(ErrorKind::CorruptedTableSchema, "unknown columns"),
        ]
        .into();
        assert!(is_schema_change(&many));
    }

    fn seeded_schema(id: u32, columns: &[&str]) -> TableSchema {
        use etl::schema::{ColumnSchema, TableName, Type};
        TableSchema::new(
            TableId::new(id),
            TableName::new("public".into(), format!("t{id}")),
            columns
                .iter()
                .zip(1..)
                .map(|(name, attnum)| {
                    ColumnSchema::new((*name).into(), Type::INT4, -1, attnum, true)
                })
                .collect(),
        )
    }

    #[test]
    fn reseed_with_the_same_schemas_cannot_help() {
        let a = seeded_schema(1, &["id", "a"]);
        let b = seeded_schema(2, &["id"]);
        let failed_with = [a.clone(), b.clone()];
        // Same schemas, in any table order: the stream fails again, so `run` stops.
        assert!(!reseed_changes_schemas(
            &failed_with,
            &[a.clone(), b.clone()]
        ));
        assert!(!reseed_changes_schemas(
            &failed_with,
            &[b.clone(), a.clone()]
        ));
        // A column more (the catalog or the registry changed): restart.
        let widened = seeded_schema(1, &["id", "a", "c"]);
        assert!(reseed_changes_schemas(&failed_with, &[widened, b.clone()]));
        // A table more or less: restart.
        assert!(reseed_changes_schemas(&failed_with, &[a]));
        assert!(reseed_changes_schemas(
            std::slice::from_ref(&b),
            &[b.clone(), seeded_schema(3, &["id"])]
        ));
    }

    #[test]
    fn unreconstructable_schema_names_the_unknown_columns_and_the_remedy() {
        use etl::etl_error;
        let unknown: EtlError =
            etl::schema::SchemaError::UnknownReplicatedColumns(vec!["x".into(), "a_old".into()])
                .into();
        assert_eq!(unknown_columns(&unknown).as_deref(), Some("x, a_old"));
        // Inside an aggregate, after an error of another kind.
        let many: EtlError =
            vec![etl_error!(ErrorKind::SourceSchemaError, "other"), unknown].into();
        assert_eq!(unknown_columns(&many).as_deref(), Some("x, a_old"));
        let message = unreconstructable_schema(&many, "apply_slot").to_string();
        for part in [
            "columns (x, a_old)",
            "cannot reconstruct",
            "walle schemas forget",
            "drop the replication slot \"apply_slot\"",
            "Known limitations",
        ] {
            assert!(message.contains(part), "{part:?} in {message}");
        }
        // No detail to name them by: the message still says what happened.
        let bare = etl_error!(ErrorKind::CorruptedTableSchema, "unknown columns");
        assert_eq!(unknown_columns(&bare), None);
        let message = unreconstructable_schema(&bare, "slot").to_string();
        assert!(
            message.contains("shows columns of a published table"),
            "{message}"
        );
    }

    #[test]
    fn memory_backpressure_off_by_default() {
        let etl = source(config()).pipeline_config().unwrap();
        assert_eq!(etl.memory_backpressure, None);
    }

    #[test]
    fn memory_backpressure_maps_to_etl_thresholds() {
        let source = source(PostgresSourceConfig {
            memory_backpressure: Some(MemoryBackpressure {
                pause_ratio: 0.9,
                resume_ratio: 0.8,
            }),
            ..config()
        });
        let etl = source.pipeline_config().unwrap();
        assert_eq!(
            etl.memory_backpressure,
            Some(MemoryBackpressureConfig {
                activate_threshold: 0.9,
                resume_threshold: 0.8,
            })
        );
    }

    fn tls_of(url: &str) -> Result<TlsConfig, String> {
        pg_connection(url).map(|c| c.tls).map_err(|e| e.to_string())
    }

    /// A PEM file in the temp dir, removed on drop.
    struct PemFile(std::path::PathBuf);

    impl PemFile {
        fn new(name: &str, contents: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("walle-{}-{name}.pem", std::process::id()));
            std::fs::write(&path, contents).expect("write pem");
            Self(path)
        }
    }

    impl Drop for PemFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[test]
    fn tls_off_without_sslmode_and_for_disable_or_prefer() {
        for query in ["", "?sslmode=disable", "?sslmode=prefer"] {
            let tls = tls_of(&format!("postgres://u:p@h/db{query}")).expect(query);
            assert!(!tls.enabled, "{query}");
        }
    }

    #[test]
    fn tls_on_for_require_and_verify_modes_with_the_root_cert_file() {
        let pem = PemFile::new(
            "roots",
            "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n",
        );
        for mode in ["require", "verify-ca", "verify-full"] {
            let url = format!(
                "postgres://u:p@h/db?sslmode={mode}&sslrootcert={}",
                pem.0.display()
            );
            let tls = tls_of(&url).expect(mode);
            assert!(tls.enabled, "{mode}");
            assert_eq!(
                tls.trusted_root_certs,
                std::fs::read_to_string(&pem.0).unwrap(),
                "{mode}"
            );
        }
    }

    #[test]
    fn tls_without_a_root_cert_file_is_a_config_error() {
        let err = tls_of("postgres://u:p@h/db?sslmode=require").unwrap_err();
        assert!(err.contains("sslrootcert"), "{err}");
    }

    #[test]
    fn unreadable_root_cert_file_is_a_config_error() {
        let err = tls_of("postgres://u:p@h/db?sslmode=verify-full&sslrootcert=/nonexistent/ca.pem")
            .unwrap_err();
        assert!(err.contains("/nonexistent/ca.pem"), "{err}");
    }

    #[test]
    fn unknown_sslmode_is_rejected() {
        let err = tls_of("postgres://u:p@h/db?sslmode=allow").unwrap_err();
        assert!(err.contains("allow"), "{err}");
    }

    #[test]
    fn other_query_parameters_are_rejected_by_name() {
        let err = tls_of("postgres://u:p@h/db?sslmode=disable&application_name=x").unwrap_err();
        assert!(err.contains("application_name"), "{err}");
    }

    /// Records fences; fails them when told to.
    #[derive(Default)]
    struct Fences {
        fenced: std::sync::Mutex<Vec<Vec<String>>>,
        fail: bool,
    }

    impl Emitter for Fences {
        fn dispatch(&self, _batch: Vec<walle_core::Change>) -> walle_core::emit::EmitFuture {
            Box::pin(async { Ok(()) })
        }

        fn dispatch_as(
            &self,
            _writer: &str,
            _batch: Vec<walle_core::Change>,
        ) -> walle_core::emit::EmitFuture {
            Box::pin(async { Ok(()) })
        }

        fn epoch(&self) -> u64 {
            1
        }

        fn fence(&self, writers: &[&str]) -> walle_core::emit::EmitFuture {
            self.fenced
                .lock()
                .unwrap()
                .push(writers.iter().map(|w| (*w).to_owned()).collect());
            let fail = self.fail;
            Box::pin(async move {
                if fail {
                    Err(walle_core::log::LogError::Backend("down".into()))
                } else {
                    Ok(())
                }
            })
        }

        fn reset(&self) {}
    }

    /// A source whose system DB refuses connections: `run` fails at the first seed.
    fn unreachable() -> PostgresSource {
        source(PostgresSourceConfig {
            system_db_url: "postgres://u:p@127.0.0.1:1/sys".into(),
            ..config()
        })
    }

    fn catalog_table(
        name: &str,
        primary_key: &[i32],
        replica_identity: char,
        indexes: Vec<CatalogIndex>,
    ) -> seed::PublishedTable {
        let column = |attnum: i32| seed::CatalogColumn {
            attname: format!("c{attnum}"),
            attnum,
            atttypid: 23,
            atttypmod: -1,
            formatted_type: "integer".into(),
            base_type_oid: 23,
            base_typmod: -1,
            base_formatted_type: "integer".into(),
            attnotnull: true,
            default_expression: None,
        };
        let table = seed::CatalogTable {
            oid: 1,
            schema_name: "public".into(),
            table_name: name.into(),
            columns: vec![column(1), column(2)],
            primary_key_attnums: primary_key.to_vec(),
            primary_key_deferrable: false,
            replica_identity,
        };
        seed::PublishedTable {
            table,
            indexes,
            published: vec!["c1".into(), "c2".into()],
        }
    }

    fn unique_index(replica_identity: bool) -> CatalogIndex {
        CatalogIndex {
            oid: 9,
            name: "u".into(),
            key_attnums: vec![2],
            primary: false,
            unique: true,
            btree: true,
            valid: true,
            immediate: true,
            partial: false,
            replica_identity,
        }
    }

    /// The initial snapshot copies the tables with a primary key or a replica identity index; the
    /// others (a unique index alone needs a declaration, and tables whose publication column list
    /// leaves out their replica identity) are named.
    #[test]
    fn initial_snapshot_includes_identity_index_tables_and_skips_tables_without_a_key() {
        let (tables, skipped) = initial_snapshot_tables(vec![
            catalog_table("a", &[1], 'd', Vec::new()),
            catalog_table("log", &[], 'f', Vec::new()),
            catalog_table("b", &[2, 1], 'd', Vec::new()),
            catalog_table("ri", &[], 'i', vec![unique_index(true)]),
            catalog_table("events", &[], 'f', vec![unique_index(false)]),
            // Changes without a key: a primary key with REPLICA IDENTITY NOTHING, and no
            // primary key under the default identity.
            catalog_table("pk_nothing", &[1], 'n', Vec::new()),
            catalog_table("append_only", &[], 'd', vec![unique_index(false)]),
            // The publication's column list leaves out the replica identity.
            seed::PublishedTable {
                published: vec!["c2".into()],
                ..catalog_table("pk_unpublished", &[1], 'd', Vec::new())
            },
            seed::PublishedTable {
                published: vec!["c1".into()],
                ..catalog_table("ri_unpublished", &[], 'i', vec![unique_index(true)])
            },
        ]);
        assert_eq!(
            tables,
            [
                ("public".into(), "a".into()),
                ("public".into(), "b".into()),
                ("public".into(), "ri".into())
            ]
        );
        assert_eq!(
            skipped,
            [
                "public.log",
                "public.events",
                "public.pk_nothing",
                "public.append_only",
                "public.pk_unpublished",
                "public.ri_unpublished"
            ]
        );
    }

    #[tokio::test]
    async fn run_fences_the_backfill_writer_before_any_pipeline() {
        let source = unreachable();
        let emitter = Arc::new(Fences::default());
        let err = source
            .run(emitter.clone(), CancellationToken::new())
            .await
            .unwrap_err();
        // The fence came first; the seed (the first pipeline step) failed after it.
        assert!(err.to_string().contains("etl"), "{err}");
        assert_eq!(
            *emitter.fenced.lock().unwrap(),
            [vec!["backfill:src".to_owned()]]
        );
        let link = source.reader_link().expect("the run's reconciler is kept");
        assert_eq!(link.reconciler.frontier(), 0);
        assert!(link.stream_schemas.get("public", "t").is_none());
    }

    /// Backfill positions continue across runs of one source: a second run on an emitter of the
    /// same epoch would otherwise assign positions the log's dedupe drops.
    #[tokio::test]
    async fn backfill_positions_continue_across_runs() {
        let source = unreachable();
        let emitter = Arc::new(Fences::default());
        source
            .run(emitter.clone(), CancellationToken::new())
            .await
            .unwrap_err();
        let first = source.reader_link().expect("first run's link");
        source
            .run(emitter, CancellationToken::new())
            .await
            .unwrap_err();
        let second = source.reader_link().expect("second run's link");
        assert!(!Arc::ptr_eq(&first.reconciler, &second.reconciler));
        assert!(Arc::ptr_eq(
            first.reconciler.counter(),
            second.reconciler.counter()
        ));
    }

    #[tokio::test]
    async fn failed_fence_ends_run_before_any_pipeline() {
        let source = unreachable();
        let emitter = Arc::new(Fences {
            fail: true,
            ..Fences::default()
        });
        let err = source
            .run(emitter, CancellationToken::new())
            .await
            .unwrap_err();
        assert!(matches!(err, SourceError::Emit(_)), "{err}");
    }
}
