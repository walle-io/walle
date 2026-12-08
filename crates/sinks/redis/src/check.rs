//! `walle check --connect` for a `redis` pipeline: one short-lived connection, read-only
//! commands (`PING`, `INFO`, `CONFIG GET`, `TYPE`), findings that mirror what the sink does at
//! start and at `XADD`. Nothing is created or changed.

use std::collections::HashMap;
use std::time::Duration;

use walle_core::preflight::{Finding, Severity};
use walle_core::sink::SinkCheck;
use walle_core::template::NameTemplate;

use crate::config::{RedisConfig, WaitAof};
use crate::conn::{Conn, connect};
use crate::redact::{redact_userinfo, scrub_text};
use crate::sink::secrets;

/// What the check owns, so its future is `'static`.
pub(crate) struct Target {
    subject: String,
    config: Result<RedisConfig, String>,
    /// `route.stream` is set: the template alone does not decide the streams.
    routed_stream: bool,
    /// The passwords of the config, removed from every message.
    secrets: Vec<String>,
}

impl Target {
    pub(crate) fn new(target: SinkCheck<'_>) -> Target {
        let config = RedisConfig::from_value(target.config).map_err(|e| e.message);
        Target {
            subject: format!("pipeline {}", target.pipeline),
            secrets: config.as_ref().map(secrets).unwrap_or_default(),
            routed_stream: target.routed_fields.contains(&"stream"),
            config,
        }
    }
}

/// Connect (bounded by `connect_timeout_ms`) as `config` says.
async fn open(config: &RedisConfig) -> Result<Conn, String> {
    let limit = Duration::from_millis(config.connect_timeout_ms);
    match tokio::time::timeout(limit, connect(config)).await {
        Ok(Ok(conn)) => Ok(conn),
        Ok(Err(e)) => Err(e.message),
        Err(_) => Err(format!("timed out after {} ms", config.connect_timeout_ms)),
    }
}

/// The `name:value` lines of an `INFO` reply.
fn info_fields(info: &str) -> HashMap<&str, &str> {
    info.lines()
        .filter_map(|line| line.trim().split_once(':'))
        .collect()
}

/// Whether `policy` can evict a stream key that has no TTL: every `allkeys-*` policy.
fn evicts_streams(policy: &str) -> bool {
    policy.starts_with("allkeys-")
}

pub(crate) async fn check(target: Target) -> Vec<Finding> {
    let scrub = |text: &str| scrub_text(&target.secrets, text);
    let finding = |check, severity, message: String| {
        Finding::new(&target.subject, check, severity, scrub(&message))
    };
    let config = match &target.config {
        Ok(config) => config,
        Err(message) => return vec![finding("connect", Severity::Fail, message.clone())],
    };
    let shown = config
        .urls()
        .iter()
        .map(|u| redact_userinfo(u))
        .collect::<Vec<_>>()
        .join(",");
    let cannot = |why: String| {
        vec![finding(
            "connect",
            Severity::Fail,
            format!("cannot connect to {shown}: {why}"),
        )]
    };

    // The first URL as a plain connection: `INFO` and `CONFIG` describe that one server (a
    // Cluster seed). A Cluster client is opened on top of it below.
    let node_config = RedisConfig {
        cluster: false,
        ..config.clone()
    };
    let node = match open(&node_config).await {
        Ok(node) => node,
        Err(why) => return cannot(why),
    };
    let ping: Result<String, _> = node.query(&redis::cmd("PING")).await;
    if let Err(e) = ping {
        return cannot(e.to_string());
    }
    let info: String = match node.query(redis::cmd("INFO").arg("server")).await {
        Ok(info) => info,
        Err(e) => return cannot(format!("INFO server: {e}")),
    };
    let fields = info_fields(&info);
    let version = match (fields.get("valkey_version"), fields.get("redis_version")) {
        (Some(v), _) => format!("valkey {v}"),
        (None, Some(v)) => format!("redis {v}"),
        _ => "unknown version".to_owned(),
    };
    // `redis_mode` (Redis, older Valkey) or `server_mode` (Valkey 8 and later).
    let mode = fields
        .get("redis_mode")
        .or_else(|| fields.get("server_mode"))
        .copied()
        .unwrap_or("unknown");
    let mut findings = Vec::new();
    match (config.cluster, mode) {
        (true, mode) if mode != "cluster" && mode != "unknown" => {
            return vec![finding(
                "connect",
                Severity::Fail,
                format!(
                    "{shown}, {version}: `cluster` is true but the server runs in {mode} mode; \
                     set cluster: false, or point url at cluster nodes"
                ),
            )];
        }
        (false, "cluster") => findings.push(finding(
            "connect",
            Severity::Warn,
            format!(
                "{shown}, {version}, cluster mode: `cluster` is false, so a stream on another \
                 node fails with MOVED; set cluster: true unless this node owns every slot"
            ),
        )),
        _ => findings.push(finding(
            "connect",
            Severity::Ok,
            format!("{shown}, {version}, {mode}"),
        )),
    }
    // The connection `XADD`s would use: for a Cluster, the discovery of every node.
    let full = if config.cluster {
        match open(config).await {
            Ok(conn) => {
                let pong: Result<String, _> = conn.query(&redis::cmd("PING")).await;
                if let Err(e) = pong {
                    return cannot(format!("cluster client: {e}"));
                }
                conn
            }
            Err(why) => return cannot(format!("cluster client: {why}")),
        }
    } else {
        node.clone()
    };

    findings.push(eviction_finding(&target, &node).await);
    findings.push(persistence_finding(&target, &node, config.wait_aof.as_ref()).await);
    findings.push(stream_finding(&target, &full, config).await);
    findings
}

async fn eviction_finding(target: &Target, node: &Conn) -> Finding {
    let finding = |severity, message: String| {
        Finding::new(
            &target.subject,
            "eviction",
            severity,
            scrub_text(&target.secrets, &message),
        )
    };
    let reply: Result<HashMap<String, String>, _> = node
        .query(
            redis::cmd("CONFIG")
                .arg("GET")
                .arg("maxmemory-policy")
                .arg("maxmemory"),
        )
        .await;
    let settings = match reply {
        Ok(settings) => settings,
        Err(e) => {
            return finding(
                Severity::Ok,
                format!("unknown: CONFIG GET is not allowed on this server ({e})"),
            );
        }
    };
    let policy = settings
        .get("maxmemory-policy")
        .map_or("unknown", String::as_str);
    let memory = match settings.get("maxmemory").map(String::as_str) {
        Some("0") | None => "maxmemory is 0 (no limit)".to_owned(),
        Some(bytes) => format!("maxmemory is {bytes} bytes"),
    };
    if evicts_streams(policy) {
        finding(
            Severity::Warn,
            format!(
                "maxmemory-policy {policy} evicts any key, streams included, once maxmemory is \
                 reached ({memory}): entries would be lost without an error; use noeviction \
                 (a full server then answers OOM and walle retries)"
            ),
        )
    } else {
        finding(
            Severity::Ok,
            format!("maxmemory-policy {policy} does not evict streams ({memory})"),
        )
    }
}

async fn persistence_finding(target: &Target, node: &Conn, wait_aof: Option<&WaitAof>) -> Finding {
    let finding = |severity, message: String| {
        Finding::new(
            &target.subject,
            "persistence",
            severity,
            scrub_text(&target.secrets, &message),
        )
    };
    let info: Result<String, _> = node.query(redis::cmd("INFO").arg("persistence")).await;
    let aof = info
        .as_deref()
        .ok()
        .and_then(|info| info_fields(info).get("aof_enabled").map(|v| *v == "1"));
    match (aof, wait_aof) {
        (Some(true), _) => finding(Severity::Ok, "AOF is enabled".into()),
        (Some(false), Some(w)) if w.local => finding(
            Severity::Fail,
            "wait_aof.local is set but the server's AOF is off (appendonly no): WAITAOF local \
             never confirms, so every pipeline is retried; enable appendonly, or drop \
             wait_aof.local"
                .into(),
        ),
        (Some(false), Some(_)) => finding(
            Severity::Ok,
            "AOF is off on this server; wait_aof waits for replicas only".into(),
        ),
        (Some(false), None) => finding(
            Severity::Ok,
            "AOF is off and wait_aof is unset: an acknowledged entry can be lost when the server \
             crashes (set wait_aof and enable appendonly if that matters)"
                .into(),
        ),
        (None, _) => finding(
            Severity::Ok,
            "unknown: INFO persistence is not allowed on this server".into(),
        ),
    }
}

async fn stream_finding(target: &Target, full: &Conn, config: &RedisConfig) -> Finding {
    let finding = |severity, message: String| {
        Finding::new(
            &target.subject,
            "stream",
            severity,
            scrub_text(&target.secrets, &message),
        )
    };
    if target.routed_stream {
        return finding(
            Severity::Ok,
            "stream keys are set by route.stream: not checked".into(),
        );
    }
    let template = match NameTemplate::parse(&config.stream) {
        Ok(t) => t,
        Err(e) => return finding(Severity::Fail, e.message),
    };
    if !template.is_static() {
        return finding(
            Severity::Ok,
            format!(
                "stream template {:?} names its keys per change: not checked",
                config.stream
            ),
        );
    }
    let key = &config.stream;
    let kind: Result<String, _> = full.query(redis::cmd("TYPE").arg(key)).await;
    match kind.as_deref() {
        Ok("stream") => finding(Severity::Ok, format!("key {key:?} is a stream")),
        Ok("none") => finding(
            Severity::Ok,
            format!("key {key:?} does not exist: the first XADD creates the stream"),
        ),
        Ok(other) => finding(
            Severity::Fail,
            format!(
                "key {key:?} holds a {other}, not a stream: every XADD fails with WRONGTYPE and \
                 the changes are parked as fatal; use another stream key"
            ),
        ),
        // A user allowed only to `XADD` may not run `TYPE`: the check cannot say, which is not
        // a failure (as for `CONFIG GET`).
        Err(e) if e.code() == Some("NOPERM") => finding(
            Severity::Ok,
            format!("unknown: TYPE is not allowed for this user, so key {key:?} was not looked at"),
        ),
        Err(e) => finding(Severity::Fail, format!("TYPE {key:?}: {e}")),
    }
}
