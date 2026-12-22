//! Throughput and latency harness: N writers insert into a source table, walle streams the
//! changes through the log into a local webhook receiver, and the run reports rows/s into the
//! log, rows/s delivered, commit-to-delivery latency and peak slot lag.
//!
//! Latency is the receiver's wall-clock time minus `txn.commit_ts`, so the source Postgres and
//! this process must share a clock (true for Docker containers, which use the host kernel's).
//!
//! Every log append and read is also timed exactly (one sample per operation), and the size of
//! `walle.log_batches` with its TOAST table is sampled while the run lasts, with retention on or
//! off (`--retention`).
//!
//! With `--sources <k>` the writers spread their batches round-robin over k source tables, each
//! its own walle source with one pipeline, and the run also reports how many log entries the
//! workers read for each row delivered (the read amplification of sources sharing a log).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use clap::{Parser, ValueEnum};
use hdrhistogram::Histogram;
use serde::Deserialize;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use walle::cli::Role;
use walle::config::Config;
use walle::run::{LogLayer, RunHooks, run_with_hooks};
use walle_core::Change;
use walle_core::health::Readiness;
use walle_core::log::{
    AppendPhase, ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset,
    OffsetRange, OldestRetained, WriterLease,
};
use walle_telemetry::Telemetry;
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const SOURCE_DB: &str = "bench_src";
const SYSTEM_DB: &str = "bench_sys";
const SAMPLE_EVERY: Duration = Duration::from_millis(500);
/// How often the size of `walle.log_batches` is sampled.
const SIZE_EVERY: Duration = Duration::from_secs(30);

/// Whether the log janitor trims the log.
#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
enum Retention {
    /// walle's defaults (`log.retention`: keep 0s, interval 1s, batch 5000, vacuum_every 5s).
    On,
    /// Nothing is trimmed: `keep: 365d`, `interval: 60s`. The janitor still reads the log's usage
    /// once a minute; it never deletes or vacuums.
    Off,
}

#[derive(Parser, Debug, Clone)]
#[command(about = "walle throughput and latency benchmark")]
struct Args {
    /// Total rows to insert.
    #[arg(long, default_value_t = 1_000_000)]
    rows: u64,
    /// Concurrent writer connections.
    #[arg(long, default_value_t = 8)]
    writers: u32,
    /// Rows per write transaction.
    #[arg(long, default_value_t = 1000)]
    batch: u64,
    /// Log partitions.
    #[arg(long, default_value_t = 16)]
    partitions: u32,
    /// Write with COPY instead of multi-row INSERT ... SELECT generate_series.
    #[arg(long)]
    copy: bool,
    /// Use this Postgres server (any database, superuser) instead of starting containers. It
    /// hosts the source database and, unless --sys-pg-url is given, walle's system database.
    #[arg(long)]
    pg_url: Option<String>,
    /// Server for walle's system database (default: a second container, or --pg-url's server).
    #[arg(long)]
    sys_pg_url: Option<String>,
    /// Pace the writers to this many rows/s in total (default: as fast as possible). Burst
    /// runs queue everything at once, so only a paced run measures steady-state latency.
    #[arg(long)]
    rate: Option<u64>,
    /// Give up if delivery has not finished this long after the first insert.
    #[arg(long, default_value_t = 1800)]
    timeout_secs: u64,
    /// Also print p50/p95/p99 of each pipeline stage, read from walle's own latency histograms.
    #[arg(long)]
    stages: bool,
    /// Run the whole bench this many times, each in fresh containers, printing every run's report
    /// and then the median, min and max of the headline numbers.
    #[arg(long, default_value_t = 1)]
    repeat: u32,
    /// Run walle's gauge sampler at this period (e.g. 5s) while measuring, to see its load.
    /// Needs the metrics capture, so it also turns on the capture.
    #[arg(long, value_parser = humantime::parse_duration)]
    sampler: Option<Duration>,
    /// The source's `batch_max_fill` in milliseconds (default: walle's default).
    #[arg(long)]
    fill_ms: Option<u64>,
    /// The source's `max_in_flight_batches` (default: walle's default).
    #[arg(long)]
    in_flight: Option<u32>,
    /// `system_db_pool.reader` (default: walle's default for the partition count).
    #[arg(long)]
    reader_pool: Option<u32>,
    /// `system_db_pool.worker` (default: walle's default for the partition count).
    #[arg(long)]
    worker_pool: Option<u32>,
    /// `on`: the log janitor trims with walle's default retention settings; `off`: it trims
    /// nothing (`keep: 365d`, `interval: 60s`).
    #[arg(long, value_enum, default_value_t = Retention::On)]
    retention: Retention,
    /// `log.retention.batch` (default: walle's default); only with `--retention on`.
    #[arg(long)]
    retention_batch: Option<u32>,
    /// `log.retention.interval` (default: walle's default); only with `--retention on`.
    #[arg(long, value_parser = humantime::parse_duration)]
    retention_interval: Option<Duration>,
    /// Run walle in `cluster.mode: distributed` (leases and a coordinator) instead of `single`.
    #[arg(long)]
    distributed: bool,
    /// How many walle instances to run inside the bench process, each with its own instance id
    /// and coordinator, sharing the partitions through leases. More than one needs
    /// `--distributed`.
    #[arg(long, default_value_t = 1)]
    workers: u32,
    /// Delay every receiver response by this many milliseconds, to model a slow sink. The
    /// receiver's latency histogram stays commit-to-arrival, so it excludes the delay itself.
    #[arg(long, default_value_t = 0)]
    receiver_latency_ms: u64,
    /// Spread the writes round-robin (one write transaction each) over this many source tables,
    /// each its own source with one pipeline to the receiver. Above 1 the report adds the log
    /// entries read by the workers per row delivered.
    #[arg(long, default_value_t = 1)]
    sources: u32,
}

/// Source `index`'s table, publication prefix and source id: `bench`, then `bench1`, `bench2`...
fn source_name(index: u32) -> String {
    if index == 0 {
        "bench".to_owned()
    } else {
        format!("bench{index}")
    }
}

/// The pipeline of source `index`: `hook`, then `hook1`, `hook2`...
fn pipeline_name(index: u32) -> String {
    if index == 0 {
        "hook".to_owned()
    } else {
        format!("hook{index}")
    }
}

/// The `sources` and `pipelines` sections: one source per table, one webhook pipeline each.
fn sources_yaml(args: &Args, src_url: &str, hook_url: &str) -> (String, String) {
    let fill = args
        .fill_ms
        .map(|ms| format!(", batch_max_fill: {ms}ms"))
        .into_iter()
        .chain(
            args.in_flight
                .map(|n| format!(", max_in_flight_batches: {n}")),
        )
        .collect::<String>();
    let mut sources = String::from("sources:\n");
    let mut pipelines = String::from("pipelines:\n");
    for index in 0..args.sources {
        let name = source_name(index);
        sources.push_str(&format!(
            "  - {{ id: {name}, kind: postgres, connection: \"{src_url}\", publication: {name}_pub{fill} }}\n"
        ));
        pipelines.push_str(&format!(
            "  - id: {}\n    source: {name}\n    sink: {{ kind: webhook, config: {{ url: \"{hook_url}\" }} }}\n",
            pipeline_name(index)
        ));
    }
    (sources, pipelines)
}

/// Pipeline stage histograms (seconds), in pipeline order.
const STAGES: [&str; 6] = [
    "walle.source.receive.latency",
    "walle.source.batch.duration",
    "walle.log.append.duration",
    "walle.worker.read.latency",
    "walle.delivery.duration",
    "walle.delivery.latency",
];

/// Gauges only the sampler records; shown under `--sampler` to prove it ran.
const SAMPLER_GAUGES: [&str; 2] = ["walle.log.lag", "walle.source.slot.lag"];

/// Worker tick phases (`walle.worker.phase.duration{phase}`).
const WORKER_PHASES: [&str; 9] = [
    "expire", "retry", "read", "blocked", "resolve", "deliver", "park", "commit", "wait",
];

/// One stage's observation count and bucket-interpolated percentiles, in milliseconds.
#[derive(Debug)]
struct StageStats {
    name: String,
    count: u64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
}

fn stats(snapshot: &Snapshot, name: &str, attributes: &[(&str, &str)]) -> StageStats {
    let ms = |q: f64| {
        snapshot
            .histogram_quantile(name, attributes, q)
            .map_or(0.0, |s| s * 1000.0)
    };
    let label = attributes
        .iter()
        .map(|(k, v)| format!("{{{k}={v}}}"))
        .collect::<String>();
    StageStats {
        name: format!("{name}{label}"),
        count: snapshot.histogram_count(name, attributes).unwrap_or(0),
        p50_ms: ms(0.50),
        p95_ms: ms(0.95),
        p99_ms: ms(0.99),
    }
}

/// Reads every stage histogram, merging all attribute series; absent stages report count 0.
async fn read_stages(capture: &MetricsCapture) -> (Vec<StageStats>, Vec<StageStats>) {
    let snapshot = capture.collect().await;
    let stages = STAGES
        .iter()
        .map(|&name| stats(&snapshot, name, &[]))
        .collect();
    // The probe histograms: one line per `phase` value, then the unlabelled ones.
    let mut probes = Vec::new();
    for phase in AppendPhase::ALL {
        let attributes = [("phase", phase.as_str())];
        probes.push(stats(
            &snapshot,
            "walle.log.append.phase.duration",
            &attributes,
        ));
    }
    probes.push(stats(&snapshot, "walle.log.visible.latency", &[]));
    probes.push(stats(&snapshot, "walle.source.batch.fill", &[]));
    for phase in WORKER_PHASES {
        let attributes = [("phase", phase)];
        probes.push(stats(&snapshot, "walle.worker.phase.duration", &attributes));
    }
    (stages, probes)
}

/// Median, minimum and maximum of `values` (the median of an even count is the middle pair's
/// mean). `None` when empty.
fn median_min_max(values: &[f64]) -> Option<(f64, f64, f64)> {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let (&min, &max) = (sorted.first()?, sorted.last()?);
    let mid = sorted.len() / 2;
    let median = if sorted.len().is_multiple_of(2) {
        (sorted[mid - 1] + sorted[mid]) / 2.0
    } else {
        sorted[mid]
    };
    Some((median, min, max))
}

/// The machine's 1-minute load average, best effort (`/proc/loadavg`, else `sysctl vm.loadavg`).
fn load_average() -> Option<f64> {
    if let Ok(text) = std::fs::read_to_string("/proc/loadavg") {
        return text.split_whitespace().next()?.parse().ok();
    }
    let out = std::process::Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .ok()?;
    // "{ 1.23 1.45 1.67 }"
    String::from_utf8(out.stdout)
        .ok()?
        .split_whitespace()
        .find_map(|word| word.parse().ok())
}

/// Prints the median, min and max of each headline number over `reports`.
fn print_summary(reports: &[Report]) {
    println!("summary over {} runs (median, min, max):", reports.len());
    type Headline = (&'static str, &'static str, fn(&Report) -> f64);
    let rows: [Headline; 14] = [
        ("receiver p50", "ms", |r| r.receiver_ms(0.50)),
        ("receiver p95", "ms", |r| r.receiver_ms(0.95)),
        ("receiver p99", "ms", |r| r.receiver_ms(0.99)),
        ("rows/s into the log", "", |r| r.log_rate()),
        ("rows/s delivered", "", |r| r.delivered_rate()),
        ("peak slot lag", "s", |r| r.slot_lag_secs()),
        ("append p50", "ms", |r| r.append_ms(0.50)),
        ("append p99", "ms", |r| r.append_ms(0.99)),
        ("append p999", "ms", |r| r.append_ms(0.999)),
        ("read p50", "ms", |r| r.read_ms(0.50)),
        ("read p99", "ms", |r| r.read_ms(0.99)),
        ("read p999", "ms", |r| r.read_ms(0.999)),
        ("final log_batches size", "MiB", |r| {
            r.final_size().map_or(0.0, |s| mib(s.table_bytes))
        }),
        ("read per delivered", "x", |r| r.read_per_delivered()),
    ];
    for (name, unit, value) in rows {
        // The read counters are reported only with several sources (one keeps today's output).
        if name == "read per delivered" && reports.first().is_some_and(|r| r.sources == 1) {
            continue;
        }
        let values: Vec<f64> = reports.iter().map(value).collect();
        if let Some((median, min, max)) = median_min_max(&values) {
            println!("  {name:<22} {median:>10.2}  {min:>10.2}  {max:>10.2} {unit}");
        }
    }
}

/// Results of one run.
#[derive(Debug)]
struct Report {
    rows: u64,
    /// `--sources`.
    sources: u32,
    delivered: u64,
    /// Log entries the workers' reads returned, over every pipeline.
    read_rows: u64,
    insert_secs: f64,
    log_secs: f64,
    delivered_secs: f64,
    latency_us: Histogram<u64>,
    peak_slot_lag_bytes: i64,
    /// Source WAL generated while inserting, bytes per second.
    wal_bytes_per_sec: f64,
    /// Per-stage latencies; empty unless `--stages`.
    stages: Vec<StageStats>,
    /// Probe histograms (append, worker phases, visible latency, batch fill); empty unless
    /// `--stages`.
    probes: Vec<StageStats>,
    /// Sampler gauges read back from the capture; empty unless `--sampler`.
    sampler_gauges: Vec<(&'static str, Option<f64>)>,
    /// Every log append's duration (ns), sorted.
    appends: Vec<u64>,
    /// Every log read's that returned entries duration (ns), sorted.
    reads: Vec<u64>,
    /// `walle.log_batches` every `SIZE_EVERY`, and once when everything was delivered.
    sizes: Vec<SizeSample>,
}

impl Report {
    fn receiver_ms(&self, q: f64) -> f64 {
        self.latency_us.value_at_quantile(q) as f64 / 1000.0
    }

    fn log_rate(&self) -> f64 {
        rate(self.rows, self.log_secs)
    }

    fn delivered_rate(&self) -> f64 {
        rate(self.delivered, self.delivered_secs)
    }

    /// Log entries read by the workers per row delivered.
    fn read_per_delivered(&self) -> f64 {
        self.read_rows as f64 / self.delivered.max(1) as f64
    }

    fn slot_lag_secs(&self) -> f64 {
        self.peak_slot_lag_bytes as f64 / self.wal_bytes_per_sec.max(1.0)
    }

    fn append_ms(&self, q: f64) -> f64 {
        quantile_ms(&self.appends, q)
    }

    fn read_ms(&self, q: f64) -> f64 {
        quantile_ms(&self.reads, q)
    }

    /// The last size sample (taken when everything was delivered).
    fn final_size(&self) -> Option<SizeSample> {
        self.sizes.last().copied()
    }

    fn print(&self, args: &Args) {
        let ms = |q: f64| self.latency_us.value_at_quantile(q) as f64 / 1000.0;
        println!(
            "rows={} writers={} batch={} partitions={} mode={} rate={}",
            self.rows,
            args.writers,
            args.batch,
            args.partitions,
            if args.copy { "copy" } else { "insert" },
            args.rate
                .map_or_else(|| "unpaced".to_owned(), |r| format!("{r}/s"))
        );
        println!("delivered:               {}", self.delivered);
        if self.sources > 1 {
            println!(
                "sources:                 {} (one pipeline each)",
                self.sources
            );
            println!(
                "rows read by workers:    {} ({:.2} per row delivered)",
                self.read_rows,
                self.read_per_delivered()
            );
        }
        println!(
            "source insert rate:      {:.0} rows/s ({:.1}s)",
            rate(self.rows, self.insert_secs),
            self.insert_secs
        );
        println!(
            "rows/s into the log:     {:.0} ({:.1}s)",
            rate(self.rows, self.log_secs),
            self.log_secs
        );
        println!(
            "rows/s delivered:        {:.0} ({:.1}s)",
            rate(self.delivered, self.delivered_secs),
            self.delivered_secs
        );
        println!(
            "commit->deliver ms:      p50 {:.1}  p95 {:.1}  p99 {:.1}  max {:.1}",
            ms(0.50),
            ms(0.95),
            ms(0.99),
            self.latency_us.max() as f64 / 1000.0
        );
        println!(
            "peak slot lag:           {} bytes ({:.1} MiB)",
            self.peak_slot_lag_bytes,
            self.peak_slot_lag_bytes as f64 / (1024.0 * 1024.0)
        );
        println!(
            "peak slot lag in time:   {:.2} s (at the {:.1} MiB/s of WAL written while inserting)",
            self.peak_slot_lag_bytes as f64 / self.wal_bytes_per_sec.max(1.0),
            self.wal_bytes_per_sec / (1024.0 * 1024.0)
        );
        println!("retention:               {:?}", args.retention);
        for (name, samples) in [("append", &self.appends), ("read", &self.reads)] {
            println!(
                "log {name:<6} ms (exact):     p50 {:.2}  p99 {:.2}  p999 {:.2}  max {:.2}  n={}",
                quantile_ms(samples, 0.50),
                quantile_ms(samples, 0.99),
                quantile_ms(samples, 0.999),
                quantile_ms(samples, 1.0),
                samples.len()
            );
        }
        println!(
            "log_batches (table + TOAST, every {}s and at the end):",
            SIZE_EVERY.as_secs()
        );
        for size in &self.sizes {
            println!(
                "  at {:>6.1}s  size {:>8.1} MiB  rows {:>7}  live {:>8.1} MiB  ({:.2}x)  dead tuples {}",
                size.at_secs,
                mib(size.table_bytes),
                size.rows,
                mib(size.live_bytes),
                size.table_bytes as f64 / size.live_bytes.max(1) as f64,
                size.dead_tuples
            );
        }
        for (name, value) in &self.sampler_gauges {
            match value {
                Some(v) => println!("sampler gauge {name}: {v}"),
                None => println!("sampler gauge {name}: not recorded"),
            }
        }
        if !self.stages.is_empty() {
            println!(
                "stages (bucket-interpolated, ms; latencies run from the source commit time):"
            );
            for stage in &self.stages {
                println!(
                    "  {:<30} p50 {:>8.1}  p95 {:>8.1}  p99 {:>8.1}  n={}",
                    stage.name, stage.p50_ms, stage.p95_ms, stage.p99_ms, stage.count
                );
            }
            println!(
                "  {:<30} p50 {:>8.1}  p95 {:>8.1}  p99 {:>8.1}  n={}",
                "receiver commit->deliver",
                ms(0.50),
                ms(0.95),
                ms(0.99),
                self.latency_us.len()
            );
            println!("probes (bucket-interpolated, ms; durations of one operation):");
            for probe in &self.probes {
                println!(
                    "  {:<52} p50 {:>8.1}  p95 {:>8.1}  p99 {:>8.1}  n={}",
                    probe.name, probe.p50_ms, probe.p95_ms, probe.p99_ms, probe.count
                );
            }
        }
    }
}

fn rate(rows: u64, secs: f64) -> f64 {
    rows as f64 / secs.max(f64::EPSILON)
}

/// Exact duration samples of one log operation, in nanoseconds.
#[derive(Default)]
struct Samples(Mutex<Vec<u64>>);

impl Samples {
    fn record(&self, started: Instant) {
        let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.0.lock().expect("lock").push(nanos);
    }

    /// The samples, sorted.
    fn sorted(&self) -> Vec<u64> {
        let mut samples = self.0.lock().expect("lock").clone();
        samples.sort_unstable();
        samples
    }
}

/// The `q` quantile of `sorted` by nearest rank (the smallest sample with at least `q` of the
/// samples at or below it), in milliseconds; 0 when empty.
fn quantile_ms(sorted: &[u64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = (q * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1] as f64 / 1e6
}

/// Times every successful `append`, and every successful `read` that returned entries (an empty
/// read is a poll, not a fetch), one exact sample each, and counts the entries reads return;
/// every other method delegates.
struct TimedLog {
    inner: Arc<dyn LogStore>,
    appends: Arc<Samples>,
    reads: Arc<Samples>,
    read_rows: Arc<AtomicU64>,
}

#[async_trait]
impl LogStore for TimedLog {
    fn partitions(&self) -> u32 {
        self.inner.partitions()
    }

    async fn identity(
        &self,
        group: &walle_core::log::ConsumerGroup,
    ) -> Result<walle_core::log::LogIdentity, LogError> {
        self.inner.identity(group).await
    }

    async fn shared_end(
        &self,
        partition: u32,
    ) -> Result<walle_core::log::Offset, walle_core::log::LogError> {
        self.inner.shared_end(partition).await
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        let started = Instant::now();
        let result = self.inner.append(lease, partition, batch).await;
        if result.is_ok() {
            self.appends.record(started);
        }
        result
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        let started = Instant::now();
        let result = self.inner.read(partition, from, max).await;
        if let Ok(entries) = &result
            && !entries.is_empty()
        {
            self.reads.record(started);
            self.read_rows
                .fetch_add(entries.len() as u64, Ordering::Relaxed);
        }
        result
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        self.inner.end(partition).await
    }

    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        self.inner.wait_for(partition, after, timeout).await
    }

    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.inner.commit(group, lease, partition, next).await
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.committed(group, partition).await
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.inner.join(group, lease, partition).await
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.inner.claim(group, lease, partition).await
    }

    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError> {
        self.inner.join_at(group, lease, partition, at).await
    }

    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.claim_existing(group, lease, partition).await
    }

    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.inner
            .commit_existing(group, lease, partition, next)
            .await
    }

    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
        self.inner.first_offset_at(partition, at_us).await
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        self.inner.oldest(partition).await
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        self.inner.floor(group, partition).await
    }
}

/// One sample of `walle.log_batches`.
#[derive(Debug, Clone, Copy)]
struct SizeSample {
    /// Seconds since the first insert.
    at_secs: f64,
    /// The table with its TOAST table (`pg_table_size`: no indexes), bytes.
    table_bytes: i64,
    /// Retained batches.
    rows: i64,
    /// Their stored (compressed) payload bytes: the live data.
    live_bytes: i64,
    /// Dead tuples of the table and of its TOAST table, as the statistics last reported them.
    dead_tuples: i64,
}

async fn sample_size(sys: &mut PgConnection, started: Instant) -> SizeSample {
    let (table_bytes, rows, live_bytes, dead_tuples): (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT pg_table_size('walle.log_batches')::int8, \
                (SELECT count(*) FROM walle.log_batches)::int8, \
                (SELECT coalesce(sum(pg_column_size(payload)), 0) FROM walle.log_batches)::int8, \
                (SELECT coalesce(sum(n_dead_tup), 0) FROM pg_stat_all_tables \
                  WHERE relid = 'walle.log_batches'::regclass \
                     OR relid = (SELECT reltoastrelid FROM pg_class \
                                 WHERE oid = 'walle.log_batches'::regclass))::int8",
    )
    .fetch_one(&mut *sys)
    .await
    .expect("sample log_batches size");
    SizeSample {
        at_secs: started.elapsed().as_secs_f64(),
        table_bytes,
        rows,
        live_bytes,
        dead_tuples,
    }
}

/// Every `SIZE_EVERY` until `stop`, then once more: the size of `walle.log_batches`.
async fn sample_sizes(
    sys_url: String,
    started: Instant,
    stop: CancellationToken,
) -> Vec<SizeSample> {
    let mut sys = PgConnection::connect(&sys_url)
        .await
        .expect("connect size sampler");
    let mut samples = Vec::new();
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            () = tokio::time::sleep(SIZE_EVERY) => {}
        }
        samples.push(sample_size(&mut sys, started).await);
    }
    samples.push(sample_size(&mut sys, started).await);
    samples
}

/// The `log` section of the config.
fn log_yaml(args: &Args) -> String {
    let retention = match args.retention {
        Retention::On => [
            args.retention_batch.map(|b| format!("batch: {b}")),
            args.retention_interval
                .map(|i| format!("interval: {}ms", i.as_millis())),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>(),
        Retention::Off => vec!["keep: 365d".to_owned(), "interval: 60s".to_owned()],
    };
    if retention.is_empty() {
        format!("log: {{ partitions: {} }}\n", args.partitions)
    } else {
        format!(
            "log: {{ partitions: {}, retention: {{ {} }} }}\n",
            args.partitions,
            retention.join(", ")
        )
    }
}

fn mib(bytes: i64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

#[derive(Deserialize)]
struct Body {
    /// Payload version; the stubs below read the v1 shape.
    version: u32,
    changes: Vec<ChangeStub>,
}

/// Just enough of a payload v1 change to measure latency.
#[derive(Deserialize)]
struct ChangeStub {
    txn: Option<TxnStub>,
}

#[derive(Deserialize)]
struct TxnStub {
    commit_ts: i64,
}

/// What the receiver has seen. Updated by the decoder task, never by the HTTP handler.
struct Delivery {
    delivered: AtomicU64,
    latency_us: Mutex<Histogram<u64>>,
    /// When the last change was seen.
    last_at: Mutex<Option<Instant>>,
}

/// Timestamps and queues each request, answering 200 at once; decoding happens off the handler
/// so the receiver itself stays cheap.
struct Receiver {
    queue: mpsc::UnboundedSender<(i64, Vec<u8>)>,
    /// Added to every response (zero: answer at once).
    delay: Duration,
}

impl Respond for Receiver {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let received_at = unix_micros();
        let _ = self.queue.send((received_at, request.body.clone()));
        ResponseTemplate::new(200).set_delay(self.delay)
    }
}

fn unix_micros() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after 1970");
    i64::try_from(since.as_micros()).expect("fits i64")
}

async fn decode(mut queue: mpsc::UnboundedReceiver<(i64, Vec<u8>)>, delivery: Arc<Delivery>) {
    while let Some((received_at, body)) = queue.recv().await {
        let body: Body = serde_json::from_slice(&body).expect("receiver got a valid webhook body");
        assert_eq!(body.version, 1, "bench decodes payload v1 only");
        let mut latency = delivery.latency_us.lock().expect("lock");
        let mut count = 0;
        for change in &body.changes {
            let commit_ts = change.txn.as_ref().map_or(received_at, |t| t.commit_ts);
            // A negative difference means clock skew; clamp so it shows up as ~0 not a panic.
            let micros = u64::try_from(received_at - commit_ts).unwrap_or(0);
            latency.saturating_record(micros);
            count += 1;
        }
        drop(latency);
        *delivery.last_at.lock().expect("lock") = Some(Instant::now());
        delivery.delivered.fetch_add(count, Ordering::SeqCst);
    }
}

async fn exec(conn: &mut PgConnection, sql: &str) {
    sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
        .execute(&mut *conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// A server that can host databases: a managed container or a user-supplied URL.
struct Server {
    _container: Option<PgContainer>,
    /// URL of the server's maintenance database.
    admin_url: String,
}

impl Server {
    async fn start(url: Option<&str>, settings: &[(&str, &str)]) -> Server {
        match url {
            Some(url) => Server {
                _container: None,
                admin_url: url.to_owned(),
            },
            None => {
                let pg = PgContainer::start_with(settings).await;
                Server {
                    admin_url: pg.url("postgres"),
                    _container: Some(pg),
                }
            }
        }
    }

    /// Recreate database `name` empty and return its URL.
    async fn fresh_db(&self, name: &str) -> String {
        let mut conn = PgConnection::connect(&self.admin_url)
            .await
            .expect("connect admin");
        exec(
            &mut conn,
            &format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
        )
        .await;
        exec(&mut conn, &format!("CREATE DATABASE {name}")).await;
        let mut url = url::Url::parse(&self.admin_url).expect("valid pg url");
        url.set_path(name);
        url.to_string()
    }
}

/// The `system_db_pool` section for the sizes given, or nothing when both are defaults.
fn system_db_pool_yaml(reader: Option<u32>, worker: Option<u32>) -> String {
    let entries: Vec<String> = [("reader", reader), ("worker", worker)]
        .into_iter()
        .filter_map(|(name, size)| size.map(|n| format!("{name}: {n}")))
        .collect();
    if entries.is_empty() {
        String::new()
    } else {
        format!("system_db_pool: {{ {} }}\n", entries.join(", "))
    }
}

/// Insert `args.rows` rows from `args.writers` connections; returns when all are committed.
async fn write_rows(src_url: &str, args: &Args, started: Instant) {
    let next = Arc::new(AtomicU64::new(0));
    let mut writers = Vec::new();
    for _ in 0..args.writers {
        let (url, next, args) = (src_url.to_owned(), Arc::clone(&next), args.clone());
        writers.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.expect("connect writer");
            loop {
                let first = next.fetch_add(args.batch, Ordering::SeqCst);
                if first >= args.rows {
                    return;
                }
                let last = (first + args.batch).min(args.rows);
                // Round-robin over the source tables, one write transaction each.
                let table = source_name(u32::try_from((first / args.batch) % u64::from(args.sources)).expect("fits u32"));
                if let Some(rate) = args.rate {
                    // Batch `first..` is due once `first` rows' worth of time has passed.
                    let due = Duration::from_secs_f64(first as f64 / rate as f64);
                    tokio::time::sleep_until((started + due).into()).await;
                }
                if args.copy {
                    let mut copy = conn
                        .copy_in_raw(&format!(
                            "COPY {table} (id, payload) FROM STDIN (FORMAT csv)"
                        ))
                        .await
                        .expect("start copy");
                    let mut data = String::new();
                    for id in first..last {
                        data.push_str(&format!("{id},{PAYLOAD}\n"));
                    }
                    copy.send(data.into_bytes()).await.expect("send copy data");
                    copy.finish().await.expect("finish copy");
                } else {
                    exec(
                        &mut conn,
                        &format!(
                            "INSERT INTO {table} SELECT g, '{PAYLOAD}' FROM generate_series({first}, {}) g",
                            last - 1
                        ),
                    )
                    .await;
                }
            }
        }));
    }
    for writer in writers {
        writer.await.expect("writer task");
    }
}

/// A payload column value of about 100 bytes.
const PAYLOAD: &str = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

/// Every `SAMPLE_EVERY`: slot lag (bytes) from the source; keeps the peak.
async fn sample(src_url: String, peak_lag: Arc<AtomicI64>, stop: CancellationToken) {
    let mut src = PgConnection::connect(&src_url)
        .await
        .expect("connect sampler");
    loop {
        let lag: Option<i64> = sqlx::query_scalar(
            "SELECT max((pg_current_wal_lsn() - confirmed_flush_lsn)::bigint) \
             FROM pg_replication_slots WHERE slot_type = 'logical' AND database = current_database()",
        )
        .fetch_one(&mut src)
        .await
        .expect("sample slot lag");
        peak_lag.fetch_max(lag.unwrap_or(0), Ordering::SeqCst);
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(SAMPLE_EVERY) => {}
        }
    }
}

async fn run_bench(args: Args) -> Report {
    assert!(
        args.rows > 0
            && args.writers > 0
            && args.batch > 0
            && args.partitions > 0
            && args.sources > 0
    );
    assert!(
        args.workers > 0 && (args.workers == 1 || args.distributed),
        "--workers above 1 needs --distributed"
    );
    // Every instance holds its own pools (a worker's is partitions + 8, a reader's the same
    // order), so several instances outgrow Postgres' default of 100 connections.
    // Several sources: each pipeline has its own pools on the system DB, and each source its own
    // slot and walsender (plus etl's table-sync ones while it starts) on the source.
    let sys_settings: &[(&str, &str)] = if args.workers > 1 || args.sources > 1 {
        &[("max_connections", "400")]
    } else {
        &[]
    };
    let src_settings: &[(&str, &str)] = if args.sources > 1 {
        &[("max_replication_slots", "64"), ("max_wal_senders", "64")]
    } else {
        &[]
    };
    let src_server = Server::start(args.pg_url.as_deref(), src_settings).await;
    let sys_server = match (&args.sys_pg_url, &args.pg_url) {
        (Some(url), _) => Server::start(Some(url), &[]).await,
        (None, Some(_)) => Server {
            _container: None,
            admin_url: src_server.admin_url.clone(),
        },
        (None, None) => Server::start(None, sys_settings).await,
    };
    let src_url = src_server.fresh_db(SOURCE_DB).await;
    let sys_url = sys_server.fresh_db(SYSTEM_DB).await;
    {
        let mut conn = PgConnection::connect(&src_url)
            .await
            .expect("connect source");
        for index in 0..args.sources {
            let name = source_name(index);
            exec(
                &mut conn,
                &format!(
                    "CREATE TABLE {name} (id bigint PRIMARY KEY, payload text NOT NULL); \
                     CREATE PUBLICATION {name}_pub FOR TABLE {name};"
                ),
            )
            .await;
        }
    }

    let delivery = Arc::new(Delivery {
        delivered: AtomicU64::new(0),
        latency_us: Mutex::new(
            Histogram::new_with_bounds(1, 3_600_000_000, 3).expect("histogram bounds"),
        ),
        last_at: Mutex::new(None),
    });
    let (queue, queue_rx) = mpsc::unbounded_channel();
    let decoder = tokio::spawn(decode(queue_rx, Arc::clone(&delivery)));
    let server = MockServer::builder()
        .disable_request_recording()
        .start()
        .await;
    Mock::given(method("POST"))
        .respond_with(Receiver {
            queue,
            delay: Duration::from_millis(args.receiver_latency_ms),
        })
        .mount(&server)
        .await;

    let (sources, pipelines) = sources_yaml(&args, &src_url, &format!("{}/hook", server.uri()));
    let yaml = format!(
        r#"
system_db: "{sys_url}"
{cluster}{log}{sources}{pools}{telemetry}{pipelines}"#,
        cluster = if args.distributed {
            "cluster: { mode: distributed }\n"
        } else {
            ""
        },
        log = log_yaml(&args),
        pools = system_db_pool_yaml(args.reader_pool, args.worker_pool),
        // A section with no exporters: nothing listens or exports, but walle then runs its
        // gauge sampler, at the interval of the capture-backed telemetry below.
        telemetry = if args.sampler.is_some() {
            "telemetry: { sample_interval: 1s }\n"
        } else {
            ""
        },
    );
    let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
    let shutdown = CancellationToken::new();
    let capture = (args.stages || args.sampler.is_some()).then(|| Arc::new(MetricsCapture::new()));
    let sampler_interval = args.sampler;
    let appends = Arc::new(Samples::default());
    let reads = Arc::new(Samples::default());
    let read_rows = Arc::new(AtomicU64::new(0));
    // Instance 0 reports into the capture; the others run with no-op telemetry. Each instance
    // gets its own instance id (a fresh one at startup) and, in distributed mode, its own
    // coordinator and leases.
    let mut instances = Vec::new();
    for index in 0..args.workers {
        let config = config.clone();
        let roles = BTreeSet::from([Role::Reader, Role::Worker]);
        let token = shutdown.clone();
        let run_capture = capture.clone().filter(|_| index == 0);
        let (layer_appends, layer_reads, layer_read_rows) = (
            Arc::clone(&appends),
            Arc::clone(&reads),
            Arc::clone(&read_rows),
        );
        let hooks = RunHooks {
            log_layer: Some(LogLayer(Arc::new(move |_, inner| {
                Arc::new(TimedLog {
                    inner,
                    appends: Arc::clone(&layer_appends),
                    reads: Arc::clone(&layer_reads),
                    read_rows: Arc::clone(&layer_read_rows),
                })
            }))),
            ..RunHooks::default()
        };
        instances.push(tokio::spawn(async move {
            let telemetry = match &run_capture {
                Some(capture) => match sampler_interval {
                    Some(interval) => capture.telemetry_sampled(interval),
                    None => capture.telemetry(),
                },
                None => Telemetry::start(None).await.expect("no-op telemetry"),
            };
            run_with_hooks(
                config,
                roles,
                None,
                token,
                &telemetry,
                &Readiness::new(),
                hooks,
            )
            .await
        }));
    }
    // The first instance stands for the process while waiting for the slot and delivery.
    let mut walle = instances.remove(0);

    wait_for_active_slots(&src_url, args.sources, &mut walle).await;

    let started = Instant::now();
    let started_wall = unix_micros();
    let peak_lag = Arc::new(AtomicI64::new(0));
    let stop_sampler = CancellationToken::new();
    let sampler = tokio::spawn(sample(
        src_url.clone(),
        Arc::clone(&peak_lag),
        stop_sampler.clone(),
    ));
    let stop_sizes = CancellationToken::new();
    let sizes = tokio::spawn(sample_sizes(sys_url.clone(), started, stop_sizes.clone()));

    let wal_before = wal_lsn(&src_url).await;
    write_rows(&src_url, &args, started).await;
    let insert_secs = started.elapsed().as_secs_f64();
    let wal_bytes_per_sec = (wal_lsn(&src_url).await - wal_before) as f64 / insert_secs;

    let deadline = started + Duration::from_secs(args.timeout_secs);
    while delivery.delivered.load(Ordering::SeqCst) < args.rows {
        if walle.is_finished() {
            panic!(
                "walle exited before delivering every row: {:?}",
                (&mut walle).await
            );
        }
        if let Some(done) = instances.iter_mut().find(|i| i.is_finished()) {
            panic!(
                "a walle instance exited before delivering every row: {:?}",
                done.await
            );
        }
        assert!(
            Instant::now() < deadline,
            "timed out: delivered {} of {} rows",
            delivery.delivered.load(Ordering::SeqCst),
            args.rows
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let delivered_at = delivery
        .last_at
        .lock()
        .expect("lock")
        .expect("delivered something");

    stop_sampler.cancel();
    sampler.await.expect("sampler task");
    stop_sizes.cancel();
    let sizes = sizes.await.expect("size sampler task");
    shutdown.cancel();
    for instance in std::iter::once(walle).chain(instances) {
        tokio::time::timeout(Duration::from_secs(60), instance)
            .await
            .expect("walle stops after shutdown")
            .expect("walle task")
            .expect("walle returns Ok after shutdown");
    }
    drop(server);
    decoder.abort();

    let log_secs = log_window_secs(&sys_url, started_wall).await;
    let (stages, probes) = match &capture {
        Some(capture) if args.stages => read_stages(capture).await,
        _ => (Vec::new(), Vec::new()),
    };
    let sampler_gauges = match (&capture, args.sampler) {
        (Some(capture), Some(_)) => {
            let snapshot = capture.collect().await;
            SAMPLER_GAUGES
                .iter()
                .map(|&name| (name, snapshot.gauge(name, &[])))
                .collect()
        }
        _ => Vec::new(),
    };
    let latency_us = delivery.latency_us.lock().expect("lock").clone();
    Report {
        rows: args.rows,
        sources: args.sources,
        delivered: delivery.delivered.load(Ordering::SeqCst),
        read_rows: read_rows.load(Ordering::SeqCst),
        insert_secs,
        log_secs,
        delivered_secs: delivered_at.duration_since(started).as_secs_f64(),
        latency_us,
        peak_slot_lag_bytes: peak_lag.load(Ordering::SeqCst),
        wal_bytes_per_sec,
        stages,
        probes,
        sampler_gauges,
        appends: appends.sorted(),
        reads: reads.sorted(),
        sizes,
    }
}

/// The source's current WAL position as a byte count.
async fn wal_lsn(src_url: &str) -> i64 {
    let mut conn = PgConnection::connect(src_url).await.expect("connect");
    sqlx::query_scalar("SELECT (pg_current_wal_lsn() - '0/0')::bigint")
        .fetch_one(&mut conn)
        .await
        .expect("query wal lsn")
}

/// Seconds from `started_wall` (Unix micros) to the newest appended batch's `created_at`, which
/// is the start time of its append transaction. NaN when the janitor has already trimmed every
/// batch (a short run with retention on).
async fn log_window_secs(sys_url: &str, started_wall: i64) -> f64 {
    let mut conn = PgConnection::connect(sys_url).await.expect("connect");
    let last_micros: Option<f64> = sqlx::query_scalar(
        "SELECT (extract(epoch FROM max(created_at)) * 1000000)::float8 FROM walle.log_batches",
    )
    .fetch_one(&mut conn)
    .await
    .expect("query log_batches");
    last_micros.map_or(f64::NAN, |last| (last - started_wall as f64) / 1e6)
}

/// Waits until `sources` replication slots of the source database are active.
async fn wait_for_active_slots(
    src_url: &str,
    sources: u32,
    walle: &mut tokio::task::JoinHandle<Result<(), walle::run::RunError>>,
) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut conn = PgConnection::connect(src_url).await.expect("connect");
    loop {
        let active: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_replication_slots WHERE database = current_database() AND active",
        )
        .fetch_one(&mut conn)
        .await
        .expect("query slots");
        if active >= i64::from(sources) {
            return;
        }
        assert!(!walle.is_finished(), "walle exited before streaming");
        assert!(
            Instant::now() < deadline,
            "{active} of {sources} replication slots active"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::main]
async fn main() {
    if let Ok(filter) = std::env::var("WALLE_LOG") {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
            .init();
    }
    let args = Args::parse();
    assert!(args.repeat > 0, "--repeat must be at least 1");
    let mut reports = Vec::new();
    for run in 1..=args.repeat {
        match load_average() {
            Some(load) => println!("run {run}/{}: load average (1m) {load:.2}", args.repeat),
            None => println!("run {run}/{}: load average unavailable", args.repeat),
        }
        let report = run_bench(args.clone()).await;
        report.print(&args);
        reports.push(report);
    }
    if reports.len() > 1 {
        print_summary(&reports);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_is_median_min_max() {
        assert_eq!(median_min_max(&[]), None);
        assert_eq!(median_min_max(&[3.0]), Some((3.0, 3.0, 3.0)));
        assert_eq!(median_min_max(&[9.0, 1.0, 4.0]), Some((4.0, 1.0, 9.0)));
        assert_eq!(
            median_min_max(&[1.0, 2.0, 3.0, 10.0]),
            Some((2.5, 1.0, 10.0))
        );
    }

    #[test]
    fn pool_flags_render_config() {
        assert_eq!(system_db_pool_yaml(None, None), "");
        assert_eq!(
            system_db_pool_yaml(Some(8), Some(9)),
            "system_db_pool: { reader: 8, worker: 9 }\n"
        );
        assert_eq!(
            system_db_pool_yaml(None, Some(9)),
            "system_db_pool: { worker: 9 }\n"
        );
    }

    #[test]
    fn quantiles_are_exact_nearest_rank() {
        assert_eq!(quantile_ms(&[], 0.99), 0.0);
        let sorted: Vec<u64> = (1..=1000).map(|i| i * 1_000_000).collect();
        assert_eq!(quantile_ms(&sorted, 0.50), 500.0);
        assert_eq!(quantile_ms(&sorted, 0.99), 990.0);
        assert_eq!(quantile_ms(&sorted, 0.999), 999.0);
        assert_eq!(quantile_ms(&sorted, 1.0), 1000.0);
        assert_eq!(quantile_ms(&sorted, 0.0), 1.0);
        assert_eq!(quantile_ms(&[7_500_000], 0.999), 7.5);
    }

    #[test]
    fn retention_flags_render_config() {
        let args =
            |extra: &[&str]| Args::parse_from(["bench", "--partitions", "4"].iter().chain(extra));
        assert_eq!(log_yaml(&args(&[])), "log: { partitions: 4 }\n");
        assert_eq!(
            log_yaml(&args(&["--retention", "off"])),
            "log: { partitions: 4, retention: { keep: 365d, interval: 60s } }\n"
        );
        assert_eq!(
            log_yaml(&args(&[
                "--retention",
                "on",
                "--retention-batch",
                "1000",
                "--retention-interval",
                "250ms"
            ])),
            "log: { partitions: 4, retention: { batch: 1000, interval: 250ms } }\n"
        );
        for retention in ["on", "off"] {
            let yaml = format!(
                "system_db: \"postgres://x/y\"\n{}",
                log_yaml(&args(&["--retention", retention]))
            );
            Config::parse_with_env(&yaml, |_| None).expect("valid config");
        }
    }

    #[test]
    fn sources_flag_renders_config() {
        let args = |n: &str| Args::parse_from(["bench", "--sources", n]);
        let (sources, pipelines) = sources_yaml(&args("1"), "postgres://s/d", "http://r/hook");
        assert_eq!(
            sources,
            "sources:\n  - { id: bench, kind: postgres, connection: \"postgres://s/d\", publication: bench_pub }\n"
        );
        assert_eq!(
            pipelines,
            "pipelines:\n  - id: hook\n    source: bench\n    sink: { kind: webhook, config: { url: \"http://r/hook\" } }\n"
        );
        let (sources, pipelines) = sources_yaml(&args("3"), "postgres://s/d", "http://r/hook");
        let yaml = format!("system_db: \"postgres://x/y\"\n{sources}{pipelines}");
        let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
        assert_eq!(config.sources.len(), 3);
        let ids: Vec<&str> = config.pipelines.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, ["hook", "hook1", "hook2"]);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn bench_sources_smoke() {
        let args = Args::parse_from([
            "bench",
            "--rows",
            "10000",
            "--partitions",
            "4",
            "--sources",
            "2",
            "--timeout-secs",
            "120",
        ]);
        let report = run_bench(args).await;
        assert_eq!(report.delivered, 10_000);
        assert!(report.read_rows >= 10_000, "{}", report.read_rows);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn bench_smoke() {
        let args = Args::parse_from([
            "bench",
            "--rows",
            "10000",
            "--timeout-secs",
            "120",
            "--stages",
        ]);
        let report = run_bench(args).await;
        assert_eq!(report.delivered, 10_000);
        assert_eq!(report.read_rows, 10_000, "one source reads each entry once");
        assert!(report.latency_us.len() == 10_000);
        assert_eq!(report.stages.len(), STAGES.len());
        assert!(!report.appends.is_empty() && !report.reads.is_empty());
        assert!(report.append_ms(0.5) > 0.0 && report.read_ms(0.5) > 0.0);
        let size = report.final_size().expect("a final size sample");
        assert!(size.table_bytes > 0, "{size:?}");
        for stage in &report.stages {
            assert!(stage.count > 0, "no observations for {}", stage.name);
            assert!(stage.p99_ms > 0.0, "p99 is zero for {}", stage.name);
            assert!(stage.p50_ms <= stage.p99_ms, "p50 > p99 for {}", stage.name);
        }
    }
}
