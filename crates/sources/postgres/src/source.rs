//! `PostgresSource`: an etl pipeline streaming one publication into walle's log.

use std::sync::Arc;

use async_trait::async_trait;
use etl::{
    config::{
        BatchConfig, InvalidatedSlotBehavior, MemoryBackpressureConfig, PgConnectionConfig,
        PipelineConfig, TableSyncCopyConfig, TcpKeepaliveConfig, TlsConfig,
    },
    pipeline::Pipeline,
    store::PostgresStore,
};
use tokio_util::sync::CancellationToken;
use walle_core::{
    SourceId,
    emit::Emitter,
    source::{Source, SourceError},
};

use crate::destination::WalleDestination;
use crate::seed;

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
    pub const DEFAULT_BATCH_MAX_FILL_MS: u64 = 50;
}

pub struct PostgresSource {
    config: PostgresSourceConfig,
}

impl PostgresSource {
    pub fn new(config: PostgresSourceConfig) -> Self {
        Self { config }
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
        let config = self.pipeline_config()?;
        let store = PostgresStore::new(config.id.clone(), config.store_pg_connection().clone())
            .await
            .map_err(etl_failure)?;
        // etl would otherwise read table schemas through helper functions in the source DB.
        seed::seed_store(
            &store,
            &self.config.connection_url,
            &self.config.publication,
            &self.config.pipeline_id,
        )
        .await
        .map_err(|e| SourceError::Other(format!("seeding etl state: {e}")))?;
        let destination = WalleDestination::new(self.config.source_id.clone(), emitter);
        let mut pipeline = Pipeline::new(config, store, destination);
        pipeline.start().await.map_err(etl_failure)?;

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
        .map_err(etl_failure)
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
            memory_backpressure: None,
        }
    }

    #[test]
    fn memory_backpressure_off_by_default() {
        let etl = PostgresSource::new(config()).pipeline_config().unwrap();
        assert_eq!(etl.memory_backpressure, None);
    }

    #[test]
    fn memory_backpressure_maps_to_etl_thresholds() {
        let source = PostgresSource::new(PostgresSourceConfig {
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
