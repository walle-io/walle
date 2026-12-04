//! The instance heartbeat (D13): every long-running process upserts its row in the instance
//! registry every 5 s with its readiness, counter totals (D14), slot stats (D15) and the pause
//! state its workers observe (D19), prunes rows
//! stale for over an hour, and removes its own row on a clean stop.
//!
//! The heartbeat never fails `run`: a registry error is logged (at most once a minute) and the
//! next tick tries again.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use walle_core::cluster::{ClusterMode, ClusterView, LeaseName, MemberId};
use walle_core::emit::Blocked;
use walle_core::health::Readiness;
use walle_core::instances::{ClusterReport, Instance, InstanceRegistry, InstanceReport, Totals};
use walle_source_postgres::SlotStatsHandle;
use walle_telemetry::TotalsReader;

use crate::config::Config;
use crate::janitor::JanitorReport;

/// How often the row is written.
pub const INTERVAL: Duration = Duration::from_secs(5);
/// Rows not written for this long are deleted by any instance.
pub const PRUNE_AFTER: Duration = Duration::from_secs(3600);
/// Longest the removal on shutdown waits for the registry.
const REMOVE_TIMEOUT: Duration = Duration::from_secs(2);
/// Minimum time between two warnings about failing heartbeats.
const WARN_EVERY: Duration = Duration::from_secs(60);

/// This process as an [`Instance`] with an empty report: `id`, `roles`, the current time as
/// `started_at`, and the digest of `config`'s `walle describe --json` output.
pub fn instance(config: &Config, id: Uuid, roles: Vec<String>) -> Result<Instance, String> {
    Ok(Instance {
        id,
        hostname: hostname(),
        version: env!("CARGO_PKG_VERSION").into(),
        roles,
        started_at: unix_micros(),
        last_seen: 0,
        config_digest: crate::describe::digest(config)?,
        report: InstanceReport {
            readiness: Readiness::new().report(),
            totals: Totals::default(),
            slots: Vec::new(),
            paused: BTreeMap::new(),
            pipelines: config.pipelines.iter().map(|p| p.id.clone()).collect(),
            blocked: None,
            log: None,
            // A `single` process reports none, like a walle older than distributed mode.
            cluster: (config.cluster_mode() == ClusterMode::Distributed).then(|| ClusterReport {
                mode: ClusterMode::Distributed,
                ..ClusterReport::default()
            }),
        },
    })
}

/// What a distributed process reports from its coordinator's last `view`: the sources it leads
/// and the partitions it holds (its unexpired leases), with the halted ones given.
pub fn cluster_report(
    view: &ClusterView,
    member: MemberId,
    halted_sources: BTreeMap<String, String>,
    halted_partitions: BTreeMap<String, BTreeMap<u32, String>>,
) -> ClusterReport {
    let mut report = ClusterReport {
        mode: ClusterMode::Distributed,
        halted_sources,
        halted_partitions,
        ..ClusterReport::default()
    };
    let held = view
        .leases
        .iter()
        .filter(|l| l.holder == Some(member) && l.expires_at >= view.now);
    for lease in held {
        match LeaseName::from_key(&lease.name) {
            Some(LeaseName::Reader { source }) => report.leads.push(source),
            Some(LeaseName::Partition {
                pipeline,
                partition,
            }) => report
                .partitions
                .entry(pipeline)
                .or_default()
                .push(partition),
            None => {}
        }
    }
    for partitions in report.partitions.values_mut() {
        partitions.sort_unstable();
    }
    report
}

/// Where the host name is looked up, in order, after `$HOSTNAME` (usually not exported, and
/// absent under systemd).
const HOSTNAME_FILES: [&str; 2] = ["/proc/sys/kernel/hostname", "/etc/hostname"];

/// `$HOSTNAME`, else the first of [`HOSTNAME_FILES`] that holds a name, else the system's host
/// name (`gethostname(2)`, for hosts without `/proc` such as macOS), else `unknown`.
fn hostname() -> String {
    hostname_from(std::env::var("HOSTNAME").ok(), &HOSTNAME_FILES, || {
        gethostname::gethostname().into_string().ok()
    })
}

fn hostname_from(
    env: Option<String>,
    files: &[&str],
    system: impl FnOnce() -> Option<String>,
) -> String {
    let named = |name: &str| {
        let name = name.trim();
        (!name.is_empty()).then(|| name.to_owned())
    };
    env.as_deref()
        .and_then(named)
        .or_else(|| {
            files.iter().find_map(|path| {
                std::fs::read_to_string(path)
                    .ok()
                    .as_deref()
                    .and_then(named)
            })
        })
        .or_else(|| system().as_deref().and_then(named))
        .unwrap_or_else(|| "unknown".into())
}

fn unix_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// What a distributed process reports as its place in the cluster, read at each beat (from the
/// coordinator's view and the readers' and workers' halted states).
pub type ClusterProbe = Arc<dyn Fn() -> ClusterReport + Send + Sync>;

/// What a heartbeat reports as `paused`: each pipeline whose workers run here, and whether their
/// gates see it paused (`ControlWatcher::subscribe`). `None` in a process without workers.
pub type PausedReader = Option<watch::Receiver<BTreeMap<String, bool>>>;

/// Writes `instance` to `registry` at once and then every `interval`, each time with the current
/// readiness, totals, slot stats and `paused` states, why its readers are blocked (from
/// `readiness`) and the log as its `janitor` last measured it, until `shutdown` fires; then
/// removes it. The `pipelines` of `instance`'s report are kept as given, and so is its
/// `cluster`, unless a `cluster` probe gives the report at each beat.
/// A change of `paused` is written at once, without waiting for the next tick, so the status
/// shows a pause applied as soon as the workers' gates have it.
#[allow(clippy::too_many_arguments)]
pub fn spawn(
    registry: Arc<dyn InstanceRegistry>,
    mut instance: Instance,
    readiness: Readiness,
    totals: TotalsReader,
    slots: SlotStatsHandle,
    mut paused: PausedReader,
    janitor: Option<watch::Receiver<JanitorReport>>,
    cluster: Option<ClusterProbe>,
    interval: Duration,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_warned: Option<Instant> = None;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                _ = ticker.tick() => {}
                () = paused_changed(&mut paused) => {}
            }
            let ready = readiness.report();
            instance.report = InstanceReport {
                // One reason for the instance: what older readers of heartbeats expect.
                blocked: Blocked::merge(ready.blocked.values()),
                readiness: ready,
                totals: totals.totals(),
                slots: slots.reports(),
                paused: paused
                    .as_mut()
                    .map(|p| p.borrow_and_update().clone())
                    .unwrap_or_default(),
                pipelines: std::mem::take(&mut instance.report.pipelines),
                log: janitor.as_ref().and_then(|j| j.borrow().log_summary()),
                cluster: match &cluster {
                    Some(probe) => Some(probe()),
                    None => instance.report.cluster.take(),
                },
            };
            // Not cancelled by `shutdown`: an upsert landing after the removal below would
            // leave a row behind. Bounded by `interval` instead.
            let beat = async {
                registry.heartbeat(&instance).await?;
                registry.prune(PRUNE_AFTER).await
            };
            let error = match tokio::time::timeout(interval, beat).await {
                Ok(Ok(_)) => continue,
                Ok(Err(error)) => error.to_string(),
                Err(_) => "timed out".into(),
            };
            if last_warned.is_none_or(|last| last.elapsed() >= WARN_EVERY) {
                tracing::warn!(%error, "cannot write the instance heartbeat");
                last_warned = Some(Instant::now());
            }
        }
        match tokio::time::timeout(REMOVE_TIMEOUT, registry.remove(instance.id)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "cannot remove this instance's heartbeat"),
            Err(_) => tracing::warn!("removing this instance's heartbeat timed out"),
        }
    })
}

/// Returns when `paused` changed; never when there is none or its sender is gone.
async fn paused_changed(paused: &mut PausedReader) {
    let Some(receiver) = paused else {
        return std::future::pending().await;
    };
    if receiver.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use walle_core::instances::{InstanceError, InstanceListing};
    use walle_testkit::MemoryInstances;

    use super::*;

    /// `MemoryInstances` that counts heartbeats and can be made to fail them.
    #[derive(Default)]
    struct Counting {
        inner: MemoryInstances,
        beats: AtomicUsize,
        fail: AtomicBool,
    }

    #[async_trait]
    impl InstanceRegistry for Counting {
        async fn heartbeat(&self, i: &Instance) -> Result<(), InstanceError> {
            self.beats.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                return Err(InstanceError::Backend("system DB unavailable".into()));
            }
            self.inner.heartbeat(i).await
        }

        async fn remove(&self, id: Uuid) -> Result<(), InstanceError> {
            self.inner.remove(id).await
        }

        async fn list(&self) -> Result<InstanceListing, InstanceError> {
            self.inner.list().await
        }

        async fn prune(&self, stale_for: Duration) -> Result<u64, InstanceError> {
            self.inner.prune(stale_for).await
        }
    }

    fn config() -> Config {
        Config::parse_with_env(
            "system_db: postgres://walle@localhost/walle\n\
             sources:\n  - { id: main, kind: postgres, connection: 'postgres://r:pw@src/app', publication: p }\n\
             pipelines:\n  - { id: orders, source: main, sink: { kind: stdout } }\n",
            |_| None,
        )
        .unwrap()
    }

    struct Running {
        registry: Arc<Counting>,
        readiness: Readiness,
        shutdown: CancellationToken,
        task: JoinHandle<()>,
        id: Uuid,
        paused: watch::Sender<BTreeMap<String, bool>>,
    }

    fn start() -> Running {
        let paused = watch::Sender::new(BTreeMap::from([("orders".to_owned(), false)]));
        let registry = Arc::new(Counting::default());
        let readiness = Readiness::new();
        let shutdown = CancellationToken::new();
        let id = Uuid::from_u128(7);
        let instance = instance(&config(), id, vec!["reader".into()]).unwrap();
        let task = spawn(
            registry.clone(),
            instance,
            readiness.clone(),
            TotalsReader::default(),
            SlotStatsHandle::new(),
            Some(paused.subscribe()),
            None,
            None,
            INTERVAL,
            shutdown.clone(),
        );
        Running {
            registry,
            readiness,
            shutdown,
            task,
            id,
            paused,
        }
    }

    /// Lets the spawned task run until it waits on the clock again.
    async fn settle() {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn writes_every_interval_with_readiness() {
        let running = start();
        let reader = running.readiness.register("reader:main");
        settle().await;
        assert_eq!(running.registry.beats.load(Ordering::SeqCst), 1);
        let first = running.registry.list().await.unwrap().instances;
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].id, running.id);
        assert_eq!(first[0].roles, ["reader"]);
        assert_eq!(
            first[0].report.paused,
            BTreeMap::from([("orders".into(), false)])
        );
        assert_eq!(
            first[0].report.pipelines,
            ["orders"],
            "its config's pipelines"
        );
        assert_eq!(first[0].report.blocked, None);
        assert_eq!(first[0].report.log, None, "no janitor");
        assert!(first[0].report.readiness.starting);
        assert!(!first[0].report.readiness.ready);

        reader.set(true);
        running.readiness.set_started();
        tokio::time::advance(INTERVAL - Duration::from_millis(1)).await;
        settle().await;
        assert_eq!(running.registry.beats.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        settle().await;
        assert_eq!(running.registry.beats.load(Ordering::SeqCst), 2);
        let second = running.registry.list().await.unwrap().instances;
        assert!(second[0].report.readiness.ready, "{second:?}");
        assert_eq!(second[0].report.readiness.components[0].name, "reader:main");

        tokio::time::advance(INTERVAL * 3).await;
        settle().await;
        assert!(running.registry.beats.load(Ordering::SeqCst) >= 3);
        running.shutdown.cancel();
        running.task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn reports_the_block_and_the_janitors_log() {
        use walle_core::emit::{AppendGate, BlockMap, Blocked};
        use walle_core::instances::LogSummary;
        use walle_core::log::Offset;
        use walle_core::retention::{LimitKind, LogUsage, PartitionUsage};

        let registry = Arc::new(Counting::default());
        let readiness = Readiness::new();
        let (gate_tx, gate) = AppendGate::channel();
        readiness.watch_blocked(gate);
        let blocked = Blocked {
            pipelines: vec!["orders".into()],
            reasons: vec![LimitKind::Bytes],
        };
        let map = BlockMap::from([("main".into(), blocked.clone())]);
        gate_tx.send_replace(map.clone());
        let report = JanitorReport {
            usage: Some(LogUsage {
                now: 50_000_000,
                partitions: vec![PartitionUsage {
                    namespace: "main".into(),
                    partition: 0,
                    physical: 1,
                    start: Offset(2),
                    end: Offset(9),
                    bytes: 70,
                    oldest: Some(20_000_000),
                }],
                groups: Vec::new(),
            }),
            blocked: Some(blocked.clone()),
            ..JanitorReport::default()
        };
        let (_janitor_tx, janitor) = watch::channel(report);
        let shutdown = CancellationToken::new();
        let task = spawn(
            registry.clone(),
            instance(&config(), Uuid::from_u128(9), vec!["reader".into()]).unwrap(),
            readiness,
            TotalsReader::default(),
            SlotStatsHandle::new(),
            None,
            Some(janitor),
            None,
            INTERVAL,
            shutdown.clone(),
        );
        settle().await;
        let listed = registry.list().await.unwrap().instances;
        let report = &listed[0].report;
        assert_eq!(report.blocked, Some(blocked.clone()));
        assert_eq!(report.readiness.blocked, map);
        assert_eq!(
            report.log,
            Some(LogSummary {
                bytes: 70,
                entries: 7,
                oldest_age_secs: Some(30),
            })
        );
        assert_eq!(report.pipelines, ["orders"]);
        shutdown.cancel();
        task.await.unwrap();
    }

    #[test]
    fn cluster_report_lists_this_members_unexpired_leases() {
        use walle_core::cluster::{ChangeSignal, LeaseRow};
        let me = MemberId(Uuid::from_u128(1));
        let other = MemberId(Uuid::from_u128(2));
        let row = |name: &str, holder: Option<MemberId>, expires_at: i64| LeaseRow {
            name: name.into(),
            holder,
            epoch: 3,
            acquired_at: 0,
            expires_at,
        };
        let view = ClusterView {
            token: ChangeSignal::new().token(),
            members: Vec::new(),
            leases: vec![
                row("partition:orders:2", Some(me), 200),
                row("partition:orders:0", Some(me), 200),
                row("partition:orders:1", Some(other), 200),
                row("partition:audit:0", Some(me), 50),
                row("reader:main", Some(me), 100),
                row("reader:other", None, 200),
            ],
            now: 100,
        };
        let halted = BTreeMap::from([("orders".to_owned(), BTreeMap::from([(2, "x".to_owned())]))]);
        let report = cluster_report(&view, me, BTreeMap::new(), halted.clone());
        assert_eq!(report.mode, ClusterMode::Distributed);
        assert_eq!(report.leads, ["main"]);
        assert_eq!(
            report.partitions,
            BTreeMap::from([("orders".to_owned(), vec![0, 2])]),
            "expired leases are not held"
        );
        assert_eq!(report.halted_partitions, halted);
        assert!(report.halted_sources.is_empty());
    }

    /// A distributed process reports what its cluster probe says at each beat.
    #[tokio::test(start_paused = true)]
    async fn reports_the_cluster_probe_at_each_beat() {
        let registry = Arc::new(Counting::default());
        let leads = Arc::new(Mutex::new(Vec::<String>::new()));
        let probe_leads = Arc::clone(&leads);
        let probe: ClusterProbe = Arc::new(move || ClusterReport {
            mode: ClusterMode::Distributed,
            leads: probe_leads.lock().unwrap().clone(),
            ..ClusterReport::default()
        });
        let shutdown = CancellationToken::new();
        let task = spawn(
            registry.clone(),
            instance(&config(), Uuid::from_u128(9), vec!["reader".into()]).unwrap(),
            Readiness::new(),
            TotalsReader::default(),
            SlotStatsHandle::new(),
            None,
            None,
            Some(probe),
            INTERVAL,
            shutdown.clone(),
        );
        settle().await;
        let listed = registry.list().await.unwrap().instances;
        assert_eq!(
            listed[0].report.cluster.clone().map(|c| c.leads),
            Some(Vec::new())
        );
        leads.lock().unwrap().push("main".into());
        tokio::time::advance(INTERVAL).await;
        settle().await;
        let listed = registry.list().await.unwrap().instances;
        let report = listed[0].report.cluster.clone().expect("a cluster report");
        assert_eq!(report.mode, ClusterMode::Distributed);
        assert_eq!(report.leads, ["main"]);
        shutdown.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn removes_on_shutdown() {
        let running = start();
        settle().await;
        assert_eq!(running.registry.list().await.unwrap().instances.len(), 1);
        running.shutdown.cancel();
        running.task.await.unwrap();
        assert!(running.registry.list().await.unwrap().instances.is_empty());
    }

    /// Collects formatted log lines.
    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Lines {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn registry_error_is_logged_not_fatal() {
        let lines = Lines::default();
        let writer = lines.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let running = start();
        running.registry.fail.store(true, Ordering::SeqCst);
        settle().await;
        for _ in 0..3 {
            tokio::time::advance(INTERVAL).await;
            settle().await;
        }
        assert_eq!(running.registry.beats.load(Ordering::SeqCst), 4);
        assert!(
            !running.task.is_finished(),
            "a failing registry never stops it"
        );
        let logged = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
        assert!(
            logged.contains("cannot write the instance heartbeat"),
            "{logged}"
        );
        assert!(logged.contains("system DB unavailable"), "{logged}");
        // At most once a minute.
        assert_eq!(logged.matches("cannot write").count(), 1, "{logged}");

        // It recovers on the next tick.
        running.registry.fail.store(false, Ordering::SeqCst);
        tokio::time::advance(INTERVAL).await;
        settle().await;
        assert_eq!(running.registry.list().await.unwrap().instances.len(), 1);
        running.shutdown.cancel();
        running.task.await.unwrap();
    }

    #[test]
    fn digest_equals_catalog_digest() {
        let config = config();
        let instance = instance(&config, Uuid::from_u128(1), Vec::new()).unwrap();
        assert_eq!(
            instance.config_digest,
            crate::describe::catalog(&config).unwrap().digest
        );
        assert_eq!(instance.config_digest.len(), 64);
        assert_eq!(instance.version, env!("CARGO_PKG_VERSION"));
        assert!(instance.started_at > 0);
    }

    #[test]
    fn hostname_falls_back_to_files_then_the_system_then_unknown() {
        let dir = std::env::temp_dir().join(format!("walle-hostname-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (blank, named) = (dir.join("blank"), dir.join("named"));
        std::fs::write(&blank, " \n").unwrap();
        std::fs::write(&named, "db-host-1\n").unwrap();
        let (blank, named) = (blank.to_str().unwrap(), named.to_str().unwrap());
        let missing = "/nonexistent/walle/hostname";

        let system = || Some("sys-host".to_owned());
        let none = || None;

        assert_eq!(
            hostname_from(Some(" from-env ".into()), &[named], system),
            "from-env"
        );
        assert_eq!(
            hostname_from(Some(String::new()), &[missing, blank, named], system),
            "db-host-1"
        );
        assert_eq!(hostname_from(None, &[named], system), "db-host-1");
        // No usable file (macOS has neither): the system call.
        assert_eq!(hostname_from(None, &[missing, blank], system), "sys-host");
        assert_eq!(
            hostname_from(None, &[missing], || Some(" \n".into())),
            "unknown"
        );
        assert_eq!(hostname_from(None, &[missing, blank], none), "unknown");
        // The real lookup names this host.
        assert_ne!(hostname(), "unknown");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn pause_change_beats_at_once() {
        let running = start();
        settle().await;
        assert_eq!(running.registry.beats.load(Ordering::SeqCst), 1);
        // Well before the next tick.
        tokio::time::advance(Duration::from_secs(1)).await;
        running
            .paused
            .send_replace(BTreeMap::from([("orders".into(), true)]));
        settle().await;
        assert_eq!(running.registry.beats.load(Ordering::SeqCst), 2);
        let listed = running.registry.list().await.unwrap().instances;
        assert_eq!(
            listed[0].report.paused,
            BTreeMap::from([("orders".into(), true)])
        );
        // The ticks go on as before.
        tokio::time::advance(INTERVAL).await;
        settle().await;
        assert_eq!(running.registry.beats.load(Ordering::SeqCst), 3);
        running.shutdown.cancel();
        running.task.await.unwrap();
    }
}
