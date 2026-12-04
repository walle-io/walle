//! Samplers recorded on a timer: the gauge sampler (log lag and parked usage, when the config has
//! a `telemetry` section) and the slot sampler (replication slot statistics, whenever readers
//! run: its latest sample goes into the heartbeat through a [`SlotStatsHandle`], and into the
//! slot gauges).
//!
//! The samplers only read, never fail `run`: every error is logged (at most once a minute per
//! subject) and the next tick tries again.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use opentelemetry::KeyValue;
use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::log::{ConsumerGroup, LogStore};
use walle_core::parking::{ParkedUsage, ParkingStore};
use walle_source_postgres::{SlotStatsHandle, slot_stats};
use walle_telemetry::{LogMetrics, SourceMetrics, WorkerMetrics};

/// Upper bound for connecting to a source and for one slot statistics query.
const SOURCE_TIMEOUT: Duration = Duration::from_secs(10);
/// Minimum time between two warnings about the same subject.
const WARN_EVERY: Duration = Duration::from_secs(60);
/// Every `wal_status` Postgres reports; the current one is 1, the others 0, so a status change
/// never leaves a stale series at 1.
const WAL_STATUSES: [&str; 4] = ["reserved", "extended", "unreserved", "lost"];

/// A source whose replication slot is sampled.
#[derive(Clone)]
pub struct SlotTarget {
    pub source: String,
    pub slot: String,
    pub connection_url: String,
}

// The connection URL carries the password, so it is never printed.
impl std::fmt::Debug for SlotTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlotTarget")
            .field("source", &self.source)
            .field("slot", &self.slot)
            .field("connection_url", &"<redacted>")
            .finish()
    }
}

/// Awaits `$sample` at once and then every `$interval`, until `$shutdown` fires (also
/// mid-sample). A macro rather than a function taking a closure, so the spawned futures stay
/// `Send`.
macro_rules! every {
    ($interval:expr, $shutdown:expr, $sample:expr) => {{
        let mut ticker = tokio::time::interval($interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = $shutdown.cancelled() => return,
                _ = ticker.tick() => {}
            }
            tokio::select! {
                () = $shutdown.cancelled() => return,
                () = $sample => {}
            }
        }
    }};
}

/// What the gauge sampler reads and records into.
pub struct SamplerContext {
    /// Pipelines (each its own consumer group) whose log lag and parked usage are sampled, each
    /// with the log view of its source, which its lag is measured in.
    pub pipelines: Vec<(String, Arc<dyn LogStore>)>,
    /// `None` when this process runs no workers.
    pub parking: Option<Arc<dyn ParkingStore>>,
    pub log_metrics: LogMetrics,
    pub worker_metrics: WorkerMetrics,
}

/// Samples gauges every `interval` until `shutdown` fires.
pub async fn run(ctx: SamplerContext, interval: Duration, shutdown: CancellationToken) {
    let mut sampler = Sampler::new(ctx);
    every!(interval, shutdown, sampler.sample());
}

/// What the slot sampler reads and records into.
pub struct SlotSamplerContext {
    pub sources: Vec<SlotTarget>,
    pub source_metrics: SourceMetrics,
    /// Where each source's latest sample is kept for the heartbeat.
    pub slots: SlotStatsHandle,
}

/// Samples every source's replication slot every `interval` until `shutdown` fires.
pub async fn run_slots(ctx: SlotSamplerContext, interval: Duration, shutdown: CancellationToken) {
    let mut sampler = SlotSampler::new(ctx);
    every!(interval, shutdown, sampler.sample());
}

/// Logs a sampling error at most once every [`WARN_EVERY`] per subject.
#[derive(Default)]
struct Warner {
    last_warned: HashMap<String, Instant>,
}

impl Warner {
    fn warn(&mut self, subject: String, message: &str, error: &dyn std::fmt::Display) {
        let now = Instant::now();
        let due = self
            .last_warned
            .get(&subject)
            .is_none_or(|last| now.duration_since(*last) >= WARN_EVERY);
        if due {
            tracing::warn!(%subject, %error, "{message}");
            self.last_warned.insert(subject, now);
        }
    }
}

struct Sampler {
    ctx: SamplerContext,
    warner: Warner,
}

impl Sampler {
    fn new(ctx: SamplerContext) -> Self {
        Self {
            ctx,
            warner: Warner::default(),
        }
    }

    async fn sample(&mut self) {
        self.sample_log_lag().await;
        self.sample_parked().await;
    }

    /// `end - committed` per pipeline group and partition; a group that never committed lags by
    /// the whole partition.
    async fn sample_log_lag(&mut self) {
        for (pipeline, log) in self.ctx.pipelines.clone() {
            let group = ConsumerGroup(pipeline.clone());
            for partition in 0..log.partitions() {
                let read = async {
                    let end = log.end(partition).await?;
                    let committed = log.committed(&group, partition).await?;
                    Ok::<_, walle_core::log::LogError>((end, committed))
                };
                match read.await {
                    Ok((end, committed)) => {
                        let lag = end.0.saturating_sub(committed.map_or(0, |offset| offset.0));
                        self.ctx.log_metrics.lag.record(
                            i64::try_from(lag).unwrap_or(i64::MAX),
                            &[
                                KeyValue::new("group", pipeline.clone()),
                                KeyValue::new("partition", i64::from(partition)),
                            ],
                        );
                    }
                    Err(error) => self.warner.warn(
                        format!("log lag {pipeline}"),
                        "cannot sample log lag",
                        &error,
                    ),
                }
            }
        }
    }

    async fn sample_parked(&mut self) {
        let Some(parking) = self.ctx.parking.clone() else {
            return;
        };
        for (pipeline, _) in self.ctx.pipelines.clone() {
            match parking.stats(&pipeline).await {
                Ok(stats) => {
                    for (status, usage) in [("retrying", stats.retrying), ("dead", stats.dead)] {
                        self.record_parked(&pipeline, status, usage);
                    }
                }
                Err(error) => self.warner.warn(
                    format!("parked {pipeline}"),
                    "cannot sample parked usage",
                    &error,
                ),
            }
        }
    }

    fn record_parked(&self, pipeline: &str, status: &'static str, usage: ParkedUsage) {
        let attributes = [
            KeyValue::new("pipeline", pipeline.to_owned()),
            KeyValue::new("status", status),
        ];
        let metrics = &self.ctx.worker_metrics;
        metrics.parked_messages.record(
            i64::try_from(usage.messages).unwrap_or(i64::MAX),
            &attributes,
        );
        metrics
            .parked_bytes
            .record(i64::try_from(usage.bytes).unwrap_or(i64::MAX), &attributes);
    }
}

struct SlotSampler {
    ctx: SlotSamplerContext,
    /// One read-only connection per source, opened lazily and dropped on error.
    connections: HashMap<String, PgConnection>,
    warner: Warner,
}

impl SlotSampler {
    fn new(ctx: SlotSamplerContext) -> Self {
        Self {
            ctx,
            connections: HashMap::new(),
            warner: Warner::default(),
        }
    }

    async fn sample(&mut self) {
        for target in self.ctx.sources.clone() {
            if let Err(error) = self.sample_slot(&target).await {
                self.ctx.slots.record(&target.source, &target.slot, None);
                // Reconnect on the next tick.
                self.connections.remove(&target.source);
                self.warner.warn(
                    format!("slot {}", target.source),
                    "cannot sample replication slot statistics",
                    &error,
                );
            }
        }
    }

    async fn sample_slot(&mut self, target: &SlotTarget) -> Result<(), String> {
        if !self.connections.contains_key(&target.source) {
            let connected = tokio::time::timeout(
                SOURCE_TIMEOUT,
                PgConnection::connect(&target.connection_url),
            )
            .await
            .map_err(|_| "connect timed out".to_owned())?
            .map_err(|error| error.to_string())?;
            self.connections.insert(target.source.clone(), connected);
        }
        let conn = self
            .connections
            .get_mut(&target.source)
            .ok_or("connection missing")?;
        let stats = tokio::time::timeout(SOURCE_TIMEOUT, slot_stats(conn, &target.slot))
            .await
            .map_err(|_| "slot statistics query timed out".to_owned())?
            .map_err(|error| error.to_string())?;
        self.ctx
            .slots
            .record(&target.source, &target.slot, stats.as_ref());
        // No slot row (first start, slot dropped): no gauge to record this tick.
        let Some(stats) = stats else {
            return Ok(());
        };
        let source = [KeyValue::new("source", target.source.clone())];
        let metrics = &self.ctx.source_metrics;
        metrics
            .slot_lag
            .record(i64::try_from(stats.lag_bytes).unwrap_or(i64::MAX), &source);
        if let Some(lag_time) = stats.lag_time {
            metrics
                .slot_lag_time
                .record(lag_time.as_secs_f64(), &source);
        }
        if let Some(safe) = stats.safe_wal_size {
            metrics.slot_safe_wal_size.record(safe, &source);
        }
        if let Some(current) = &stats.wal_status {
            for status in WAL_STATUSES {
                metrics.slot_wal_status.record(
                    i64::from(status == current),
                    &[
                        KeyValue::new("source", target.source.clone()),
                        KeyValue::new("status", status),
                    ],
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use walle_core::log::{ConsumerLease, Offset, WriterLease};
    use walle_core::parking::{NewParked, ParkedStatus};
    use walle_telemetry::testing::MetricsCapture;
    use walle_testkit::{MemoryLog, MemoryParking, change};

    #[tokio::test]
    async fn sampler_records_log_lag_and_parked() {
        let capture = MetricsCapture::new();
        let telemetry = capture.telemetry();
        let meter = telemetry.meter();
        let log = Arc::new(MemoryLog::new(2));
        let writer = WriterLease {
            writer: "w".into(),
            epoch: 1,
        };
        let batch = |lsns: &[u64]| lsns.iter().map(|&l| change("s", l, 1)).collect::<Vec<_>>();
        log.append(&writer, 0, batch(&[1, 2, 3, 4, 5]))
            .await
            .unwrap();
        log.append(&writer, 1, batch(&[6, 7])).await.unwrap();
        let lease = ConsumerLease {
            member: "m".into(),
            epoch: 1,
        };
        log.commit(&ConsumerGroup("p1".into()), &lease, 0, Offset(2))
            .await
            .unwrap();

        let parking = Arc::new(MemoryParking::new());
        let parked = |offset: u64, status| NewParked {
            partition: 0,
            log_offset: Offset(offset),
            group_key: bytes::Bytes::from_static(b"k"),
            change: change("s", offset, 1),
            status,
            attempts: 1,
            next_attempt_at: None,
            last_error: None,
            error_info: Default::default(),
        };
        parking
            .park(
                "p1",
                vec![
                    parked(0, ParkedStatus::Retrying),
                    parked(1, ParkedStatus::Dead),
                    parked(2, ParkedStatus::Dead),
                ],
                0,
                None,
            )
            .await
            .unwrap();

        let mut sampler = Sampler::new(SamplerContext {
            pipelines: vec![("p1".into(), log.clone() as Arc<dyn LogStore>)],
            parking: Some(parking),
            log_metrics: LogMetrics::new(&meter),
            worker_metrics: WorkerMetrics::new(&meter),
        });
        sampler.sample().await;

        let snapshot = capture.collect().await;
        // Partition 0: end 5, committed 2. Partition 1 never committed: lag is its whole end.
        let lag = |partition: &str| {
            snapshot.gauge(
                "walle.log.lag",
                &[("group", "p1"), ("partition", partition)],
            )
        };
        assert_eq!(lag("0"), Some(3.0));
        assert_eq!(lag("1"), Some(2.0));
        let parked = |name: &str, status: &str| {
            snapshot.gauge(name, &[("pipeline", "p1"), ("status", status)])
        };
        assert_eq!(parked("walle.parked.messages", "retrying"), Some(1.0));
        assert_eq!(parked("walle.parked.messages", "dead"), Some(2.0));
        assert!(parked("walle.parked.bytes", "dead").unwrap() > 0.0);
    }

    #[tokio::test]
    async fn unreachable_source_reports_no_lag() {
        let slots = SlotStatsHandle::new();
        let mut sampler = SlotSampler::new(SlotSamplerContext {
            sources: vec![SlotTarget {
                source: "main".into(),
                slot: "walle_apply_main".into(),
                // Nothing listens on port 1.
                connection_url: "postgres://walle@127.0.0.1:1/src".into(),
            }],
            source_metrics: SourceMetrics::new(&MetricsCapture::new().meter()),
            slots: slots.clone(),
        });
        sampler.sample().await;
        assert_eq!(
            slots.reports(),
            vec![walle_core::instances::SlotReport {
                source: "main".into(),
                slot: "walle_apply_main".into(),
                lag_bytes: None,
                wal_status: None,
                active: false,
            }]
        );
        assert!(sampler.connections.is_empty());
    }
}
