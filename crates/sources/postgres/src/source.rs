//! `PostgresSource`: an etl pipeline streaming one publication into walle's log.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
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
use tokio_util::sync::CancellationToken;
use walle_core::{
    SourceId,
    emit::Emitter,
    schema::SchemaRegistry,
    source::{Source, SourceError},
};

use walle_telemetry::SourceMetrics;

use crate::destination::{InFlight, Recorder, WalleDestination};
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

pub struct PostgresSource {
    config: PostgresSourceConfig,
    /// Where every table schema the stream shows is registered before its changes are emitted.
    schemas: Arc<dyn SchemaRegistry>,
    recorder: Recorder,
}

impl PostgresSource {
    pub fn new(config: PostgresSourceConfig, schemas: Arc<dyn SchemaRegistry>) -> Self {
        let recorder = Recorder::noop(&config.source_id);
        Self {
            config,
            schemas,
            recorder,
        }
    }

    /// Record into `metrics` instead of the default no-op meter.
    pub fn with_metrics(mut self, metrics: SourceMetrics) -> Self {
        self.recorder = Recorder::new(metrics, &self.config.source_id);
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
         the changes still in the slot are lost. See the README, \"Known limitations\", DDL on a \
         published table. etl pipeline: {err}"
    ))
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
        emitter: &Arc<dyn Emitter>,
        in_flight: &Arc<InFlight>,
        shutdown: &CancellationToken,
    ) -> etl::error::EtlResult<()> {
        // The last pipeline may have left emits in flight, or failed ones; this one replays from
        // etl's last durable checkpoint, so its first write waits for them and resets the emitter.
        in_flight.require_reset();
        // A fresh destination per pipeline: its registration cache is keyed by etl's snapshot id,
        // which stays the initial one while the seeded schema changes between pipelines.
        let destination = WalleDestination::new(
            self.config.source_id.clone(),
            Arc::clone(emitter),
            Arc::clone(&self.schemas),
        )
        .with_text_fallback(text_fallback)
        .with_recorder(self.recorder.clone())
        .with_in_flight(Arc::clone(in_flight))
        .with_max_in_flight(self.config.max_in_flight)
        .with_drain_timeout(Duration::from_millis(config.shutdown_drain_timeout_ms));
        let mut pipeline = Pipeline::new(config, store, destination);
        pipeline.start().await?;

        // `wait` owns the pipeline's tasks once polled and aborts them if dropped, so keep the
        // one future alive across a shutdown request.
        let wait = pipeline.wait();
        tokio::pin!(wait);
        tokio::select! {
            result = &mut wait => result,
            () = shutdown.cancelled() => {
                pipeline.shutdown();
                wait.await
            }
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
        let in_flight = Arc::new(InFlight::default());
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
            let result = self
                .run_pipeline(
                    config,
                    store,
                    seeded.text_fallback,
                    &emitter,
                    &in_flight,
                    &shutdown,
                )
                .await;
            let err = match result {
                Ok(()) => return Ok(()),
                Err(err) => err,
            };
            let now = Instant::now();
            if shutdown.is_cancelled()
                || !is_schema_change(&err)
                || !restart_allowed(last_restart, now)
            {
                return Err(etl_failure(err));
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
}
