//! Throughput and latency harness: N writers insert into a source table, walle streams the
//! changes through the log into a local webhook receiver, and the run reports rows/s into the
//! log, rows/s delivered, commit-to-delivery latency and peak slot lag.
//!
//! Latency is the receiver's wall-clock time minus `txn.commit_ts`, so the source Postgres and
//! this process must share a clock (true for Docker containers, which use the host kernel's).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use hdrhistogram::Histogram;
use serde::Deserialize;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use walle::cli::Role;
use walle::config::Config;
use walle::run::run;
use walle_telemetry::Telemetry;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const SOURCE_DB: &str = "bench_src";
const SYSTEM_DB: &str = "bench_sys";
const SAMPLE_EVERY: Duration = Duration::from_millis(500);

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

/// One stage's observation count and bucket-interpolated percentiles, in milliseconds.
#[derive(Debug)]
struct StageStats {
    name: &'static str,
    count: u64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
}

/// Reads every stage histogram, merging all attribute series; absent stages report count 0.
async fn read_stages(capture: &MetricsCapture) -> Vec<StageStats> {
    let snapshot = capture.collect().await;
    STAGES
        .iter()
        .map(|&name| {
            let ms = |q: f64| {
                snapshot
                    .histogram_quantile(name, &[], q)
                    .map_or(0.0, |s| s * 1000.0)
            };
            StageStats {
                name,
                count: snapshot.histogram_count(name, &[]).unwrap_or(0),
                p50_ms: ms(0.50),
                p95_ms: ms(0.95),
                p99_ms: ms(0.99),
            }
        })
        .collect()
}

/// Results of one run.
#[derive(Debug)]
struct Report {
    rows: u64,
    delivered: u64,
    insert_secs: f64,
    log_secs: f64,
    delivered_secs: f64,
    latency_us: Histogram<u64>,
    peak_slot_lag_bytes: i64,
    /// Source WAL generated while inserting, bytes per second.
    wal_bytes_per_sec: f64,
    /// Per-stage latencies; empty unless `--stages`.
    stages: Vec<StageStats>,
}

impl Report {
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
        }
    }
}

fn rate(rows: u64, secs: f64) -> f64 {
    rows as f64 / secs.max(f64::EPSILON)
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
}

impl Respond for Receiver {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let received_at = unix_micros();
        let _ = self.queue.send((received_at, request.body.clone()));
        ResponseTemplate::new(200)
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
    async fn start(url: Option<&str>) -> Server {
        match url {
            Some(url) => Server {
                _container: None,
                admin_url: url.to_owned(),
            },
            None => {
                let pg = PgContainer::start().await;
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
                if let Some(rate) = args.rate {
                    // Batch `first..` is due once `first` rows' worth of time has passed.
                    let due = Duration::from_secs_f64(first as f64 / rate as f64);
                    tokio::time::sleep_until((started + due).into()).await;
                }
                if args.copy {
                    let mut copy = conn
                        .copy_in_raw("COPY bench (id, payload) FROM STDIN (FORMAT csv)")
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
                            "INSERT INTO bench SELECT g, '{PAYLOAD}' FROM generate_series({first}, {}) g",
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
    assert!(args.rows > 0 && args.writers > 0 && args.batch > 0 && args.partitions > 0);
    let src_server = Server::start(args.pg_url.as_deref()).await;
    let sys_server = match (&args.sys_pg_url, &args.pg_url) {
        (Some(url), _) => Server::start(Some(url)).await,
        (None, Some(_)) => Server {
            _container: None,
            admin_url: src_server.admin_url.clone(),
        },
        (None, None) => Server::start(None).await,
    };
    let src_url = src_server.fresh_db(SOURCE_DB).await;
    let sys_url = sys_server.fresh_db(SYSTEM_DB).await;
    {
        let mut conn = PgConnection::connect(&src_url)
            .await
            .expect("connect source");
        exec(
            &mut conn,
            "CREATE TABLE bench (id bigint PRIMARY KEY, payload text NOT NULL); \
             CREATE PUBLICATION bench_pub FOR TABLE bench;",
        )
        .await;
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
        .respond_with(Receiver { queue })
        .mount(&server)
        .await;

    let yaml = format!(
        r#"
system_db: "{sys_url}"
log: {{ partitions: {partitions} }}
sources:
  - {{ id: bench, kind: postgres, connection: "{src_url}", publication: bench_pub }}
pipelines:
  - id: hook
    source: bench
    sink: {{ kind: webhook, config: {{ url: "{uri}/hook" }} }}
"#,
        partitions = args.partitions,
        uri = server.uri(),
    );
    let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
    let shutdown = CancellationToken::new();
    let roles = BTreeSet::from([Role::Reader, Role::Worker]);
    let token = shutdown.clone();
    let capture = args.stages.then(|| Arc::new(MetricsCapture::new()));
    let run_capture = capture.clone();
    let mut walle = tokio::spawn(async move {
        let telemetry = match &run_capture {
            Some(capture) => capture.telemetry(),
            None => Telemetry::start(None).await.expect("no-op telemetry"),
        };
        run(config, roles, token, &telemetry).await
    });

    wait_for_active_slot(&src_url, &mut walle).await;

    let started = Instant::now();
    let started_wall = unix_micros();
    let peak_lag = Arc::new(AtomicI64::new(0));
    let stop_sampler = CancellationToken::new();
    let sampler = tokio::spawn(sample(
        src_url.clone(),
        Arc::clone(&peak_lag),
        stop_sampler.clone(),
    ));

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
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(60), walle)
        .await
        .expect("walle stops after shutdown")
        .expect("walle task")
        .expect("walle returns Ok after shutdown");
    drop(server);
    decoder.abort();

    let log_secs = log_window_secs(&sys_url, started_wall).await;
    let stages = match &capture {
        Some(capture) => read_stages(capture).await,
        None => Vec::new(),
    };
    let latency_us = delivery.latency_us.lock().expect("lock").clone();
    Report {
        rows: args.rows,
        delivered: delivery.delivered.load(Ordering::SeqCst),
        insert_secs,
        log_secs,
        delivered_secs: delivered_at.duration_since(started).as_secs_f64(),
        latency_us,
        peak_slot_lag_bytes: peak_lag.load(Ordering::SeqCst),
        wal_bytes_per_sec,
        stages,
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
/// is the start time of its append transaction.
async fn log_window_secs(sys_url: &str, started_wall: i64) -> f64 {
    let mut conn = PgConnection::connect(sys_url).await.expect("connect");
    let last_micros: f64 = sqlx::query_scalar(
        "SELECT (extract(epoch FROM max(created_at)) * 1000000)::float8 FROM walle.log_batches",
    )
    .fetch_one(&mut conn)
    .await
    .expect("query log_batches");
    (last_micros - started_wall as f64) / 1e6
}

async fn wait_for_active_slot(
    src_url: &str,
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
        if active > 0 {
            return;
        }
        assert!(!walle.is_finished(), "walle exited before streaming");
        assert!(Instant::now() < deadline, "no active replication slot");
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
    let report = run_bench(args.clone()).await;
    report.print(&args);
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(report.latency_us.len() == 10_000);
        assert_eq!(report.stages.len(), STAGES.len());
        for stage in &report.stages {
            assert!(stage.count > 0, "no observations for {}", stage.name);
            assert!(stage.p99_ms > 0.0, "p99 is zero for {}", stage.name);
            assert!(stage.p50_ms <= stage.p99_ms, "p50 > p99 for {}", stage.name);
        }
    }
}
