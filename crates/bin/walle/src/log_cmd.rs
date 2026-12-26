//! `walle log`: what the internal log holds and who holds it back (`status`), and forgetting a
//! consumer group whose pipeline is gone (`forget-group`).
//!
//! Like `walle dlq`, these connect to the system DB only and never migrate: `main` refuses a
//! system DB that is not current before [`connect_and_run_log`] runs. [`run_log`] works against
//! any [`LogRetention`] and [`InstanceRegistry`], so it is testable without a database.

use std::io::{BufRead, Write};

use crate::config::Config;
use crate::run::RunError;
use crate::system::{PoolRole, Purpose, SystemDb};
use bytesize::ByteSize;
use walle_api::catalog::LogSettings;
use walle_api::dto::{BacklogState, BlockedView, LimitsView, LogStatus};
use walle_api::ops::log::{live, log_status, replay_holds};
use walle_core::instances::{InstanceError, InstanceRegistry};
use walle_core::log::{LogError, SHARED_LABEL};
use walle_core::replay::{ReplayError, ReplayId, ReplayState, ReplayStore, forget_pipeline};
use walle_core::retention::{ForgetBy, LogRetention, is_replay_group};

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct LogArgs {
    #[command(subcommand)]
    pub action: LogAction,
}

#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum LogAction {
    /// What the log holds per namespace, who blocks appends and which consumer groups are
    /// orphaned (the same as `GET /api/v1/log`).
    Status {
        /// Print the status as JSON, in the shape of `GET /api/v1/log`.
        #[arg(long)]
        json: bool,
    },
    /// Forget a consumer group whose pipeline is no longer configured, so retention stops
    /// waiting for it, and fail its open replays. A pipeline that comes back later starts at the
    /// log start.
    ForgetGroup {
        /// The group's id: the removed pipeline's id.
        id: String,
        /// Do not ask for confirmation.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum LogCmdError {
    #[error("pipeline {0} is configured; remove it from the config first")]
    Configured(String),
    #[error(
        "pipeline {id} is configured on running instance {instances}; remove it from their \
         configs (and let them restart) first"
    )]
    ConfiguredElsewhere { id: String, instances: String },
    #[error("group {group} belongs to replay {id}; cancel the replay")]
    Replay { group: String, id: String },
    #[error("no consumer group {0:?} in the log")]
    UnknownGroup(String),
    #[error("not confirmed: pass --yes to forget a group without a terminal")]
    ConfirmationRequired,
    #[error("aborted")]
    Aborted,
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Replays(#[from] ReplayError),
    #[error(transparent)]
    Instances(#[from] InstanceError),
    #[error("cannot reach the system DB: {0}")]
    Connect(#[from] sqlx::Error),
    #[error(transparent)]
    System(#[from] RunError),
    #[error("cannot write output: {0}")]
    Io(#[from] std::io::Error),
    #[error("cannot encode output: {0}")]
    Json(#[from] serde_json::Error),
}

/// The `log.*` settings the log status shows.
pub fn log_settings(config: &Config) -> LogSettings {
    LogSettings {
        keep: config.log.retention.keep,
        interval: config.log.retention.interval,
        orphan_grace: config.log.orphan_grace,
        backlog: config.backlog_limits_default(),
        replay_max_running: config.log.replay.max_running,
    }
}

/// The OS user running the command, as the audit record's actor.
pub(crate) fn actor() -> String {
    ["USER", "LOGNAME", "USERNAME"]
        .iter()
        .find_map(|name| std::env::var(name).ok().filter(|v| !v.is_empty()))
        .unwrap_or_else(|| "unknown".to_owned())
}

/// Connect to the config's system DB and run `action` against it.
pub async fn connect_and_run_log(
    config: &Config,
    action: LogAction,
    out: &mut dyn Write,
) -> Result<(), LogCmdError> {
    use std::io::IsTerminal as _;

    let system = SystemDb::connect(config, Purpose::Cli).await?;
    // A log that never started has no `log_meta` row: opening it would create the log with this
    // config's partition count, so read-only commands stop here.
    if !system.log_started(PoolRole::Api).await? {
        return match action {
            LogAction::Status { json: true } => {
                writeln!(out, "{}", serde_json::json!({ "started": false }))?;
                Ok(())
            }
            LogAction::Status { json: false } => {
                writeln!(
                    out,
                    "the log has not started yet (no walle process has run against this system DB)"
                )?;
                Ok(())
            }
            LogAction::ForgetGroup { id, .. } => Err(LogCmdError::UnknownGroup(id)),
        };
    }
    // The system DB is current (checked by `main`), so neither store applies anything.
    let log = system.retention(PoolRole::Api).await?;
    let instances = system.instances(PoolRole::Api).await?;
    let replays = system.replays(PoolRole::Api).await?;
    let stdin = std::io::stdin();
    let mut input = stdin.lock();
    let interactive = stdin.is_terminal();
    run_log(
        LogStores {
            retention: log.as_ref(),
            replays: replays.as_ref(),
            instances: instances.as_ref(),
        },
        config,
        action,
        &actor(),
        interactive.then_some(&mut input as &mut dyn BufRead),
        out,
    )
    .await
}

/// An error when a live instance's config has pipeline `id`.
async fn refuse_running(instances: &dyn InstanceRegistry, id: &str) -> Result<(), LogCmdError> {
    let listing = instances.list().await?;
    let running: Vec<String> = live(&listing)
        .filter(|i| i.report.pipelines.iter().any(|p| p == id))
        .map(|i| format!("{} ({})", i.hostname, i.id))
        .collect();
    if running.is_empty() {
        return Ok(());
    }
    Err(LogCmdError::ConfiguredElsewhere {
        id: id.to_owned(),
        instances: running.join(", "),
    })
}

/// The stores the log commands work on.
#[derive(Clone, Copy)]
pub struct LogStores<'a> {
    pub retention: &'a dyn LogRetention,
    pub replays: &'a dyn ReplayStore,
    pub instances: &'a dyn InstanceRegistry,
}

/// Run `action`. `input` is where the confirmation is read from; `None` when there is no
/// terminal to ask on.
pub async fn run_log(
    stores: LogStores<'_>,
    config: &Config,
    action: LogAction,
    actor: &str,
    input: Option<&mut dyn BufRead>,
    out: &mut dyn Write,
) -> Result<(), LogCmdError> {
    let LogStores {
        retention,
        replays,
        instances,
    } = stores;
    match action {
        LogAction::Status { json } => {
            let usage = retention.usage().await?;
            let physical = retention.physical_bytes().await?;
            let orphans = retention.orphans().await?;
            let listing = instances.list().await?;
            let configured = config.pipelines.iter().map(|p| p.id.clone()).collect();
            let holds = replay_holds(retention, &usage, config.log.retention.keep).await?;
            let status = log_status(
                &usage,
                &holds,
                physical,
                orphans,
                &listing,
                &log_settings(config),
                &configured,
            );
            if json {
                serde_json::to_writer_pretty(&mut *out, &status)?;
                writeln!(out)?;
            } else {
                write_status(out, &status)?;
            }
        }
        LogAction::ForgetGroup { id, yes } => {
            if let Some((_, replay)) = is_replay_group(&id) {
                return Err(LogCmdError::Replay {
                    id: replay.to_owned(),
                    group: id,
                });
            }
            if config.pipelines.iter().any(|p| p.id == id) {
                return Err(LogCmdError::Configured(id));
            }
            // A group whose pipeline runs elsewhere would lose its range with no discard record.
            refuse_running(instances, &id).await?;
            let usage = retention.usage().await?;
            let held: Vec<_> = usage.groups.iter().filter(|g| g.group == id).collect();
            let open = [ReplayState::Pending, ReplayState::Running];
            let open: Vec<ReplayId> = replays
                .list(Some(&id), &open)
                .await?
                .into_iter()
                .map(|replay| replay.id)
                .collect();
            if held.is_empty()
                && open.is_empty()
                && !retention.orphans().await?.iter().any(|(g, _)| *g == id)
            {
                return Err(LogCmdError::UnknownGroup(id));
            }
            let entries: u64 = held.iter().map(|g| g.entries).sum();
            let bytes: u64 = held.iter().map(|g| g.bytes).sum();
            writeln!(
                out,
                "group {id} holds {entries} entries ({}) in {} partitions of the log",
                ByteSize(bytes),
                held.len()
            )?;
            if !open.is_empty() {
                let open: Vec<&str> = open.iter().map(|id| id.0.as_str()).collect();
                writeln!(out, "its open replays fail with it: {}", open.join(", "))?;
            }
            if !yes {
                let Some(input) = input else {
                    return Err(LogCmdError::ConfirmationRequired);
                };
                write!(out, "Forget it? [y/N] ")?;
                out.flush()?;
                let mut answer = String::new();
                input.read_line(&mut answer)?;
                if !matches!(answer.trim(), "y" | "Y" | "yes" | "Yes") {
                    return Err(LogCmdError::Aborted);
                }
                // An instance may have started it while the question was on screen.
                refuse_running(instances, &id).await?;
            }
            let by = ForgetBy::Cli {
                actor: actor.to_owned(),
            };
            let forgotten = forget_pipeline(retention, replays, &id, by).await?;
            for replay in &forgotten.replays {
                writeln!(out, "failed replay {replay}")?;
            }
            writeln!(
                out,
                "forgot {id} ({} partitions released)",
                forgotten.partitions
            )?;
        }
    }
    Ok(())
}

/// `limits` as one line: each limit set, then the policy.
pub(crate) fn limits_line(limits: &LimitsView) -> String {
    let mut set = Vec::new();
    if let Some(bytes) = limits.max_bytes {
        set.push(format!("max_bytes {}", ByteSize(bytes)));
    }
    if let Some(messages) = limits.max_messages {
        set.push(format!("max_messages {messages}"));
    }
    if let Some(age) = limits.max_age_secs {
        set.push(format!("max_age {age}s"));
    }
    if set.is_empty() {
        set.push("no limit".to_owned());
    }
    format!("{}; discard: {}", set.join(", "), limits.discard)
}

/// Why a namespace's source is held: the pipelines, or that none reads it (decision N8).
fn block_line(blocked: &BlockedView) -> String {
    match blocked.pipelines.is_empty() {
        true => format!(
            "no pipeline reads it and it reached log.backlog ({})",
            blocked.reasons.join(", ")
        ),
        false => format!(
            "held by {} ({})",
            blocked.pipelines.join(", "),
            blocked.reasons.join(", ")
        ),
    }
}

fn write_status(out: &mut dyn Write, status: &LogStatus) -> std::io::Result<()> {
    writeln!(
        out,
        "log: {} entries, {} payload, {} on disk",
        status.entries,
        ByteSize(status.bytes),
        ByteSize(status.physical_bytes)
    )?;
    match status.oldest_age_secs {
        Some(age) => writeln!(out, "oldest entry: {age:.0}s old")?,
        None => writeln!(out, "oldest entry: none (the log is empty)")?,
    }
    writeln!(
        out,
        "retention: keep {}s, every {}s",
        status.retention.keep_secs, status.retention.interval_secs
    )?;
    let held: Vec<String> = status
        .namespaces
        .iter()
        .filter_map(|ns| {
            let b = ns.blocked.as_ref()?;
            Some(format!("{}: {}", ns.id, block_line(b)))
        })
        .collect();
    match held.is_empty() {
        true => writeln!(out, "blocked: no")?,
        false => writeln!(out, "BLOCKED: appends are held; {}", held.join("; "))?,
    }
    for ns in &status.namespaces {
        writeln!(
            out,
            "namespace {}: {} entries, {}, oldest {}",
            ns.id,
            ns.entries,
            ByteSize(ns.size),
            ns.oldest
                .map_or_else(|| "-".to_owned(), |age| format!("{age:.0}s"))
        )?;
        if ns.id == SHARED_LABEL && ns.entries > 0 {
            writeln!(
                out,
                "  written before log namespaces: each pipeline reads its source's entries here \
                 first (its backlog's shared part), then its own namespace"
            )?;
        }
        if let Some(b) = &ns.blocked {
            writeln!(out, "  BLOCKED: {}", block_line(b))?;
        }
        if let Some(u) = &ns.unconsumed {
            let (what, now) = match u.limits.discard.as_str() {
                "old" => (
                    "trimmed from its front to log.backlog",
                    u.state == BacklogState::Discarding,
                ),
                _ => (
                    "its reader waits at log.backlog",
                    u.state == BacklogState::Blocking,
                ),
            };
            writeln!(
                out,
                "  unconsumed: no pipeline reads it (none configured, or not joined yet); \
                 {what} ({}){}",
                limits_line(&u.limits),
                if now { ", at the limit now" } else { "" }
            )?;
        }
        writeln!(
            out,
            "  {:<10} {:>12} {:>12} {:>12}",
            "PARTITION", "START", "END", "BYTES"
        )?;
        for p in &ns.partitions {
            writeln!(
                out,
                "  {:<10} {:>12} {:>12} {:>12}",
                p.partition,
                p.start,
                p.end,
                ByteSize(p.bytes).to_string()
            )?;
        }
    }
    writeln!(
        out,
        "{:<24} {:>12} {:>12} {:>12} {:>10}",
        "GROUP", "BACKLOG", "BYTES", "OLDEST", "CONFIGURED"
    )?;
    for g in status.groups.iter().filter(|g| g.replay.is_none()) {
        writeln!(
            out,
            "{:<24} {:>12} {:>12} {:>12} {:>10}",
            g.group,
            g.entries,
            ByteSize(g.bytes).to_string(),
            g.oldest_age_secs
                .map_or_else(|| "-".to_owned(), |age| format!("{age:.0}s")),
            if g.configured { "yes" } else { "no" }
        )?;
    }
    for g in &status.groups {
        if let Some(replay) = &g.replay {
            writeln!(
                out,
                "replay {} of pipeline {}: {} entries behind the end of the log, {} of them ({}) \
                 held by it alone; it holds the log until it ends",
                replay.id,
                replay.pipeline,
                g.entries,
                replay.held_entries,
                ByteSize(replay.held_bytes)
            )?;
        }
    }
    if status
        .groups
        .iter()
        .any(|g| !g.configured && g.replay.is_none())
    {
        writeln!(
            out,
            "groups not configured on any running instance (nor in this config) hold retention \
             until forgotten, and never block a reader; if their pipelines were removed, run \
             `walle log forget-group <id>`"
        )?;
    }
    if status.orphans.is_empty() {
        writeln!(out, "orphaned groups: none")?;
    }
    for o in &status.orphans {
        let when = match &o.forget_at {
            Some(at) => format!("forgotten at {at}"),
            None => "never forgotten automatically (log.orphan_grace is null)".to_owned(),
        };
        writeln!(
            out,
            "orphaned group {}: {} entries ({}), {when}; run `walle log forget-group {}` to forget it now",
            o.group,
            o.entries,
            ByteSize(o.bytes),
            o.group
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
    use walle_testkit::{MemoryInstances, MemoryLog, MemoryReplays};

    use super::*;

    const YAML: &str = "
system_db: postgres://u:pw@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw@127.0.0.1:1/app', publication: pub }
pipelines:
  - { id: p1, source: main, sink: { kind: stdout } }
";

    fn config() -> Config {
        Config::parse_with_env(YAML, |_| None).unwrap()
    }

    /// A log with groups `p1` (configured) and `gone` (not), each at the start of a partition
    /// that holds 3 appended batches.
    async fn log() -> MemoryLog {
        let log = MemoryLog::new(1);
        let writer = WriterLease {
            writer: "reader:main".into(),
            epoch: 1,
        };
        for lsn in 1..=3 {
            log.append(&writer, 0, vec![walle_testkit::change("main", lsn, 1)])
                .await
                .unwrap();
        }
        for group in ["p1", "gone"] {
            let lease = ConsumerLease {
                member: "m".into(),
                epoch: 1,
            };
            let group = ConsumerGroup(group.to_owned());
            assert_eq!(log.join(&group, &lease, 0).await.unwrap(), Offset(0));
        }
        log
    }

    async fn run(
        log: &MemoryLog,
        action: LogAction,
        input: Option<&str>,
    ) -> (Result<(), LogCmdError>, String) {
        let mut out = Vec::new();
        let mut cursor = input.map(|text| Cursor::new(text.to_owned()));
        let result = run_log(
            LogStores {
                retention: log,
                replays: &MemoryReplays::new(Arc::new(log.clone())),
                instances: &MemoryInstances::new(),
            },
            &config(),
            action,
            "alice",
            cursor.as_mut().map(|c| c as &mut dyn BufRead),
            &mut out,
        )
        .await;
        (result, String::from_utf8(out).unwrap())
    }

    fn forget(id: &str, yes: bool) -> LogAction {
        LogAction::ForgetGroup { id: id.into(), yes }
    }

    #[tokio::test]
    async fn log_status_json_matches_api_shape() {
        let log = log().await;
        let (result, out) = run(&log, LogAction::Status { json: true }, None).await;
        result.unwrap();
        let json: serde_json::Value = serde_json::from_str(&out).unwrap();
        let mut keys: Vec<&str> = json
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "blocked",
                "bytes",
                "entries",
                "groups",
                "namespaces",
                "oldest_age_secs",
                "orphans",
                "partitions",
                "physical_bytes",
                "retention"
            ]
        );
        assert_eq!(json["entries"], 3);
        // Every namespace's partitions: the shared range's partition 0, then the default
        // namespace's, each by its logical index, with its physical number.
        assert_eq!(json["partitions"].as_array().unwrap().len(), 2);
        assert_eq!(json["partitions"][1]["end"], 3);
        assert_eq!(json["partitions"][1]["partition"], 0);
        assert_eq!(json["partitions"][1]["physical"], 1);
        assert_eq!(json["namespaces"][1]["id"], MemoryLog::DEFAULT_NAMESPACE);
        assert_eq!(json["namespaces"][1]["partitions"][0]["end"], 3);
        assert_eq!(json["blocked"], serde_json::Value::Null);
        assert_eq!(json["retention"]["keep_secs"], 0);
        // The very same value the API serves.
        let usage = log.usage().await.unwrap();
        let listing = MemoryInstances::new().list().await.unwrap();
        let api = log_status(
            &usage,
            &[],
            log.physical_bytes().await.unwrap(),
            Vec::new(),
            &listing,
            &log_settings(&config()),
            &["p1".to_owned()].into(),
        );
        let api = serde_json::to_value(api).unwrap();
        assert_eq!(
            json["partitions"][1]["entries"],
            api["partitions"][1]["entries"]
        );
        for (cli, api) in json["groups"]
            .as_array()
            .unwrap()
            .iter()
            .zip(api["groups"].as_array().unwrap())
        {
            for key in ["group", "entries", "bytes", "configured"] {
                assert_eq!(cli[key], api[key], "{key}");
            }
        }
        // Every group, configured or not, with its backlog.
        assert_eq!(
            json["groups"],
            serde_json::json!([
                { "group": "gone", "entries": 3, "bytes": json["groups"][0]["bytes"],
                  "oldest_age_secs": json["groups"][0]["oldest_age_secs"], "configured": false },
                { "group": "p1", "entries": 3, "bytes": json["groups"][1]["bytes"],
                  "oldest_age_secs": json["groups"][1]["oldest_age_secs"], "configured": true },
            ])
        );
        assert!(json["groups"][0]["bytes"].as_u64().unwrap() > 0);
        assert!(json["groups"][0]["oldest_age_secs"].is_f64());
    }

    /// A log as `walle log status` sees it at a fixed clock: the shared range (2 entries left,
    /// partition 0), `main` (read by `orders`, held by it) and `billing` (no pipeline: held to
    /// `log.backlog`, trimmed under `discard: old`), with one running reader.
    fn namespaced_status() -> LogStatus {
        use walle_core::emit::{BlockMap, Blocked};
        use walle_core::retention::{GroupUsage, LimitKind, LogUsage, PartitionUsage};
        const SEC: i64 = 1_000_000;
        let partition =
            |namespace: &str, partition, physical, start, end, bytes, oldest: Option<i64>| {
                PartitionUsage {
                    namespace: namespace.into(),
                    partition,
                    physical,
                    start: Offset(start),
                    end: Offset(end),
                    bytes,
                    oldest: oldest.map(|at| at * SEC),
                }
            };
        let usage = LogUsage {
            now: 100 * SEC,
            partitions: vec![
                partition("", 0, 0, 3, 5, 200, Some(40)),
                partition("", 1, 1, 7, 7, 0, None),
                partition("main", 0, 2, 5, 11, 600, Some(90)),
                partition("main", 1, 3, 7, 7, 0, None),
                partition("billing", 0, 4, 0, 2, 2048, Some(95)),
                partition("billing", 1, 5, 0, 0, 0, None),
            ],
            groups: (0..2)
                .map(|p| GroupUsage {
                    group: "orders".into(),
                    namespace: Some("main".into()),
                    partition: p,
                    committed: Offset(if p == 0 { 3 } else { 7 }),
                    floor: None,
                    entries: if p == 0 { 8 } else { 0 },
                    shared_entries: if p == 0 { 2 } else { 0 },
                    bytes: if p == 0 { 800 } else { 0 },
                    oldest: (p == 0).then_some(40 * SEC),
                })
                .collect(),
        };
        let mut reader = walle_testkit::instances_conformance::instance(1);
        reader.last_seen = usage.now;
        reader.report.readiness.blocked = BlockMap::from([(
            "main".into(),
            Blocked {
                pipelines: vec!["orders".into()],
                reasons: vec![LimitKind::Messages],
            },
        )]);
        let listing = walle_core::instances::InstanceListing {
            now: usage.now,
            instances: vec![reader],
        };
        let settings = LogSettings {
            keep: std::time::Duration::from_secs(3600),
            interval: std::time::Duration::from_secs(60),
            orphan_grace: None,
            backlog: walle_core::retention::BacklogLimits {
                max_messages: None,
                max_bytes: Some(1 << 10),
                max_age: None,
                discard: walle_core::retention::BacklogDiscard::Old,
            },
            replay_max_running: 1,
        };
        log_status(
            &usage,
            &[],
            65536,
            Vec::new(),
            &listing,
            &settings,
            &["orders".to_owned()].into(),
        )
    }

    /// N12: the text groups the partitions by namespace (each by its logical index), says which
    /// one is blocked and by whom, and that a namespace no pipeline reads is trimmed to
    /// `log.backlog`; `--json` carries the same grouping, with each partition's physical number.
    #[test]
    fn log_status_groups_partitions_by_namespace() {
        let status = namespaced_status();
        let mut out = Vec::new();
        write_status(&mut out, &status).unwrap();
        let text = String::from_utf8(out).unwrap();
        let golden = "\
log: 10 entries, 2.8 KiB payload, 64.0 KiB on disk
oldest entry: 60s old
retention: keep 3600s, every 60s
BLOCKED: appends are held; main: held by orders (max_messages)
namespace shared: 2 entries, 200 B, oldest 60s
  written before log namespaces: each pipeline reads its source's entries here first (its backlog's shared part), then its own namespace
  PARTITION         START          END        BYTES
  0                     3            5        200 B
  1                     7            7          0 B
namespace main: 6 entries, 600 B, oldest 10s
  BLOCKED: held by orders (max_messages)
  PARTITION         START          END        BYTES
  0                     5           11        600 B
  1                     7            7          0 B
namespace billing: 2 entries, 2.0 KiB, oldest 5s
  unconsumed: no pipeline reads it (none configured, or not joined yet); trimmed from its front to log.backlog (max_bytes 1.0 KiB; discard: old), at the limit now
  PARTITION         START          END        BYTES
  0                     0            2      2.0 KiB
  1                     0            0          0 B
GROUP                         BACKLOG        BYTES       OLDEST CONFIGURED
orders                              8        800 B          60s        yes
orphaned groups: none
";
        assert_eq!(text, golden, "\n{text}");

        let json = serde_json::to_value(&status).unwrap();
        let grouped: Vec<(String, Vec<(u64, u64)>)> = json["namespaces"]
            .as_array()
            .unwrap()
            .iter()
            .map(|ns| {
                let partitions = ns["partitions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| {
                        assert_eq!(p["namespace"], ns["id"], "{p}");
                        (
                            p["partition"].as_u64().unwrap(),
                            p["physical"].as_u64().unwrap(),
                        )
                    })
                    .collect();
                (ns["id"].as_str().unwrap().to_owned(), partitions)
            })
            .collect();
        assert_eq!(
            grouped,
            [
                ("shared".to_owned(), vec![(0, 0), (1, 1)]),
                ("main".to_owned(), vec![(0, 2), (1, 3)]),
                ("billing".to_owned(), vec![(0, 4), (1, 5)]),
            ]
        );
        assert_eq!(
            json["namespaces"][1]["blocked"]["sources"],
            serde_json::json!(["main"])
        );
        assert_eq!(json["namespaces"][2]["unconsumed"]["state"], "discarding");
        assert_eq!(json["namespaces"][0]["unconsumed"], serde_json::Value::Null);
    }

    /// Before any orphan is judged (no `log_orphans` row), the text status still lists every
    /// group with its backlog and flags the unconfigured one.
    #[tokio::test]
    async fn log_status_text_lists_every_group() {
        let log = log().await;
        let (result, out) = run(&log, LogAction::Status { json: false }, None).await;
        result.unwrap();
        let line = |group: &str| {
            out.lines()
                .find(|l| l.starts_with(group))
                .unwrap_or_else(|| panic!("no line for {group}: {out}"))
                .split_whitespace()
                .collect::<Vec<_>>()
        };
        let gone = line("gone ");
        assert_eq!((gone[1], gone.last().copied()), ("3", Some("no")), "{out}");
        let p1 = line("p1 ");
        assert_eq!((p1[1], p1.last().copied()), ("3", Some("yes")), "{out}");
        assert!(out.contains("never block a reader"), "{out}");
        assert!(out.contains("orphaned groups: none"), "{out}");
    }

    #[tokio::test]
    async fn log_status_text_names_orphans() {
        let log = log().await;
        log.mark_orphans(&["gone".to_owned()].into(), &["p1".to_owned()].into())
            .await
            .unwrap();
        let (result, out) = run(&log, LogAction::Status { json: false }, None).await;
        result.unwrap();
        assert!(out.contains("3 entries"), "{out}");
        assert!(out.contains("orphaned group gone"), "{out}");
        assert!(out.contains("walle log forget-group gone"), "{out}");
    }

    #[tokio::test]
    async fn forget_group_refuses_configured_pipeline() {
        let log = log().await;
        let (result, _) = run(&log, forget("p1", true), None).await;
        let error = result.unwrap_err();
        assert_eq!(
            error.to_string(),
            "pipeline p1 is configured; remove it from the config first"
        );
        // Nothing changed.
        assert!(
            log.usage()
                .await
                .unwrap()
                .groups
                .iter()
                .any(|g| g.group == "p1")
        );
        assert!(log.audit_rows().await.is_empty());
    }

    /// A registry listing fixed instances as they are.
    struct Listed(Vec<walle_core::instances::Instance>);

    #[async_trait::async_trait]
    impl InstanceRegistry for Listed {
        async fn heartbeat(
            &self,
            _: &walle_core::instances::Instance,
        ) -> Result<(), InstanceError> {
            Ok(())
        }
        async fn remove(&self, _: uuid::Uuid) -> Result<(), InstanceError> {
            Ok(())
        }
        async fn list(&self) -> Result<walle_core::instances::InstanceListing, InstanceError> {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as i64;
            let instances = self
                .0
                .iter()
                .cloned()
                .map(|mut i| {
                    i.last_seen += now;
                    i
                })
                .collect();
            Ok(walle_core::instances::InstanceListing { now, instances })
        }
        async fn prune(&self, _: std::time::Duration) -> Result<u64, InstanceError> {
            Ok(0)
        }
    }

    /// A group whose pipeline a running instance has is refused, naming the instance; a stale
    /// instance does not count.
    #[tokio::test]
    async fn forget_group_refuses_pipeline_running_elsewhere() {
        use walle_core::health::Readiness;
        use walle_core::instances::{Instance, InstanceReport, Totals};

        let log = log().await;
        // `last_seen` relative to now.
        let instance = |n: u128, last_seen: i64| Instance {
            id: uuid::Uuid::from_u128(n),
            hostname: format!("host-{n}"),
            version: "0".into(),
            roles: vec!["worker".into()],
            started_at: 0,
            last_seen,
            config_digest: String::new(),
            report: InstanceReport {
                readiness: Readiness::new().report(),
                totals: Totals::default(),
                slots: Vec::new(),
                paused: std::collections::BTreeMap::new(),
                pipelines: vec!["gone".into()],
                blocked: None,
                log: None,
                cluster: None,
            },
        };
        let forget_with = async |instances: Listed| {
            let mut out = Vec::new();
            run_log(
                LogStores {
                    retention: &log,
                    replays: &MemoryReplays::new(Arc::new(log.clone())),
                    instances: &instances,
                },
                &config(),
                forget("gone", true),
                "alice",
                None,
                &mut out,
            )
            .await
        };
        let error = forget_with(Listed(vec![instance(1, -600_000_000), instance(2, 0)]))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, LogCmdError::ConfiguredElsewhere { id, .. } if id == "gone"),
            "{error:?}"
        );
        let message = error.to_string();
        assert!(message.contains("host-2"), "{message}");
        assert!(
            !message.contains("host-1"),
            "a stale instance is named: {message}"
        );
        assert!(log.audit_rows().await.is_empty());
        assert!(
            log.usage()
                .await
                .unwrap()
                .groups
                .iter()
                .any(|g| g.group == "gone")
        );
        // Only the stale instance has it: forgotten.
        forget_with(Listed(vec![instance(1, -600_000_000)]))
            .await
            .unwrap();
        assert_eq!(log.audit_rows().await.len(), 1);
    }

    /// An open replay of `pipeline`, of the whole of partition 0, in `log`.
    async fn replay(log: &MemoryLog, pipeline: &str) -> (MemoryReplays, ReplayId) {
        use walle_core::replay::{ReplayRange, ReplaySpec, Selection};
        let store = MemoryReplays::new(Arc::new(log.clone()));
        let spec = ReplaySpec {
            pipeline: pipeline.into(),
            target: None,
            selection: Selection::Offsets,
            ranges: vec![ReplayRange {
                partition: 0,
                from: Offset(0),
                to: Offset(3),
                cursor: None,
            }],
            tables: Vec::new(),
            keys: Vec::new(),
            rate: None,
            from_log_start: false,
        };
        let source = MemoryLog::DEFAULT_NAMESPACE.into();
        let id = store.create(&source, spec, None).await.unwrap().id;
        (store, id)
    }

    async fn run_with(
        log: &MemoryLog,
        store: &MemoryReplays,
        action: LogAction,
    ) -> (Result<(), LogCmdError>, String) {
        let mut out = Vec::new();
        let stores = LogStores {
            retention: log,
            replays: store,
            instances: &MemoryInstances::new(),
        };
        let ran = run_log(stores, &config(), action, "alice", None, &mut out).await;
        (ran, String::from_utf8(out).unwrap())
    }

    #[tokio::test]
    async fn forget_group_refuses_replay_group() {
        let log = log().await;
        let (store, id) = replay(&log, "p1").await;
        let group = format!("p1~{id}");
        let (result, _) = run_with(&log, &store, forget(&group, true)).await;
        assert_eq!(
            result.unwrap_err().to_string(),
            format!("group {group} belongs to replay {id}; cancel the replay")
        );
        let replay = store.get(&id).await.unwrap().unwrap();
        assert_eq!(replay.state, ReplayState::Pending);
        let groups = log.usage().await.unwrap().groups;
        assert!(groups.iter().any(|g| g.group == group));
        assert!(log.audit_rows().await.is_empty());
    }

    /// Forgetting a removed pipeline fails its open replays, after naming them; also when they are
    /// all that is left of it.
    #[tokio::test]
    async fn forget_group_fails_the_pipelines_replays() {
        let log = log().await;
        for _ in 0..2 {
            let (store, id) = replay(&log, "gone").await;
            let (refused, out) = run_with(&log, &store, forget("gone", false)).await;
            assert!(matches!(refused, Err(LogCmdError::ConfirmationRequired)));
            let named = format!("its open replays fail with it: {id}");
            assert!(out.contains(&named), "{out}");
            assert!(store.get(&id).await.unwrap().unwrap().failure.is_none());
            let (result, out) = run_with(&log, &store, forget("gone", true)).await;
            result.unwrap();
            assert!(out.contains(&format!("failed replay {id}")), "{out}");
            let failed = store.get(&id).await.unwrap().unwrap();
            assert_eq!(failed.state, ReplayState::Failed);
            let groups = log.usage().await.unwrap().groups;
            let left: Vec<_> = groups.iter().map(|g| g.group.as_str()).collect();
            assert_eq!(left, ["p1"]);
        }
    }

    /// `walle log status` shows a replay's group as a replay: with what it alone holds, not among
    /// the pipelines, not as an orphan and not as something to forget.
    #[tokio::test]
    async fn log_status_shows_a_replay_as_one() {
        let log = log().await;
        log.forget_group("gone", ForgetBy::Grace).await.unwrap();
        let (store, id) = replay(&log, "p1").await;
        let group = format!("p1~{id}");
        let orphans = [group.clone()].into();
        log.mark_orphans(&orphans, &[].into()).await.unwrap();
        log.commit(
            &ConsumerGroup("p1".into()),
            &ConsumerLease {
                member: "m".into(),
                epoch: 1,
            },
            0,
            Offset(2),
        )
        .await
        .unwrap();
        let (result, out) = run_with(&log, &store, LogAction::Status { json: false }).await;
        result.unwrap();
        assert!(
            out.contains(&format!(
                "replay {id} of pipeline p1: 3 entries behind the end of the log, 2 of them"
            )),
            "{out}"
        );
        assert!(!out.contains(&group), "{out}");
        assert!(!out.contains("forget-group"), "{out}");
        assert!(out.contains("orphaned groups: none"), "{out}");
        let (result, out) = run_with(&log, &store, LogAction::Status { json: true }).await;
        result.unwrap();
        let json: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(json["orphans"], serde_json::json!([]));
        assert_eq!(json["groups"][0].get("replay"), None, "a pipeline's group");
        let shown = &json["groups"][1];
        assert_eq!(
            (&shown["group"], &shown["configured"]),
            (&group.into(), &true.into())
        );
        let replay = &shown["replay"];
        assert_eq!(
            (&replay["id"], &replay["pipeline"]),
            (&id.0.into(), &"p1".into())
        );
        assert_eq!(replay["held_entries"], 2);
        assert!(replay["held_bytes"].as_u64() > Some(0));
    }

    /// A pipeline that an instance starts running while the operator reads the prompt is not
    /// forgotten.
    #[tokio::test]
    async fn forget_group_checks_the_instances_again_after_the_prompt() {
        /// Lists `after` from the second call on, nothing before.
        struct Late {
            calls: std::sync::atomic::AtomicUsize,
            after: Listed,
        }
        #[async_trait::async_trait]
        impl InstanceRegistry for Late {
            async fn heartbeat(
                &self,
                _: &walle_core::instances::Instance,
            ) -> Result<(), InstanceError> {
                Ok(())
            }
            async fn remove(&self, _: uuid::Uuid) -> Result<(), InstanceError> {
                Ok(())
            }
            async fn list(&self) -> Result<walle_core::instances::InstanceListing, InstanceError> {
                let calls = &self.calls;
                let mut listing = self.after.list().await?;
                if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    listing.instances.clear();
                }
                Ok(listing)
            }
            async fn prune(&self, _: std::time::Duration) -> Result<u64, InstanceError> {
                Ok(0)
            }
        }
        let log = log().await;
        let (store, id) = replay(&log, "gone").await;
        let mut instance = walle_testkit::instances_conformance::instance(1);
        instance.last_seen = 0;
        instance.report.pipelines = vec!["gone".into()];
        let instances = Late {
            calls: 0.into(),
            after: Listed(vec![instance]),
        };
        let stores = LogStores {
            retention: &log,
            replays: &store,
            instances: &instances,
        };
        let mut out = Vec::new();
        let mut yes = Cursor::new("y\n");
        let action = forget("gone", false);
        let result = run_log(stores, &config(), action, "alice", Some(&mut yes), &mut out).await;
        assert!(
            matches!(&result, Err(LogCmdError::ConfiguredElsewhere { id, .. }) if id == "gone"),
            "{result:?}"
        );
        assert!(log.audit_rows().await.is_empty());
        assert!(store.get(&id).await.unwrap().unwrap().failure.is_none());
    }

    #[tokio::test]
    async fn forget_group_releases_retention() {
        let log = log().await;
        let (result, out) = run(&log, forget("gone", true), None).await;
        result.unwrap();
        assert!(out.contains("group gone holds 3 entries"), "{out}");
        let usage = log.usage().await.unwrap();
        assert!(usage.groups.iter().all(|g| g.group != "gone"));
        assert!(usage.groups.iter().any(|g| g.group == "p1"));
        let audit = log.audit_rows().await;
        assert_eq!(audit.len(), 1);
        assert_eq!(audit[0].actor, "alice");
        assert_eq!(audit[0].actor_kind, "cli");
        assert_eq!(audit[0].resource, "pipeline:gone");
        // Forgetting it again finds nothing.
        let (result, _) = run(&log, forget("gone", true), None).await;
        assert!(matches!(result, Err(LogCmdError::UnknownGroup(_))));
    }

    #[tokio::test]
    async fn forget_group_asks_unless_yes() {
        let log = log().await;
        // No terminal and no --yes: refused, nothing forgotten.
        let (result, _) = run(&log, forget("gone", false), None).await;
        assert!(matches!(result, Err(LogCmdError::ConfirmationRequired)));
        // A terminal, answered no (or nothing).
        for answer in ["n\n", "\n", ""] {
            let (result, out) = run(&log, forget("gone", false), Some(answer)).await;
            assert!(matches!(result, Err(LogCmdError::Aborted)), "{answer:?}");
            assert!(out.contains("Forget it? [y/N]"), "{out}");
        }
        assert!(log.audit_rows().await.is_empty());
        // Answered yes.
        let (result, _) = run(&log, forget("gone", false), Some("y\n")).await;
        result.unwrap();
        assert_eq!(log.audit_rows().await.len(), 1);
    }
}
