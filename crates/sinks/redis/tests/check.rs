//! `SinkFactory::check` (what `walle check --connect` runs) against a real server (Docker). Run
//! with `cargo test -p walle-sink-redis --test check -- --ignored`. One container per test.

use std::time::Duration;

use serde_json::json;
use walle_core::preflight::{Finding, Severity};
use walle_core::sink::{DeliveryGuarantee, SinkCheck, SinkFactory};
use walle_sink_redis::RedisSinkFactory;
use walle_testkit::redis::{RedisContainer, RedisServerConfig, command};

async fn check(config: serde_json::Value, routed: &[&str]) -> Vec<Finding> {
    RedisSinkFactory
        .check(SinkCheck {
            pipeline: "p1",
            delivery: DeliveryGuarantee::AtLeastOnce,
            config,
            routed_fields: routed,
            retry_max: Duration::from_secs(60),
        })
        .expect("redis has a check")
        .await
}

fn find<'a>(findings: &'a [Finding], check: &str) -> &'a Finding {
    let all: Vec<_> = findings.iter().filter(|f| f.check == check).collect();
    assert_eq!(all.len(), 1, "{check}: {findings:?}");
    all[0]
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn redis_check_reports_a_plain_server() {
    let redis = RedisContainer::start().await;
    let findings = check(json!({"url": redis.url(), "stream": "cdc"}), &[]).await;
    assert!(findings.iter().all(|f| f.subject == "pipeline p1"));
    let connect = find(&findings, "connect");
    assert_eq!(connect.severity, Severity::Ok, "{connect:?}");
    assert!(
        connect.message.contains("standalone")
            && (connect.message.contains("valkey ") || connect.message.contains("redis ")),
        "{connect:?}"
    );
    assert_eq!(find(&findings, "eviction").severity, Severity::Ok);
    // AOF off and no wait_aof: informational.
    let persistence = find(&findings, "persistence");
    assert_eq!(persistence.severity, Severity::Ok, "{persistence:?}");
    assert!(
        persistence.message.contains("AOF is off"),
        "{persistence:?}"
    );
    let stream = find(&findings, "stream");
    assert_eq!(stream.severity, Severity::Ok, "{stream:?}");
    assert!(stream.message.contains("does not exist"), "{stream:?}");
    // Looking created nothing.
    assert_eq!(command(redis.port(), &["DBSIZE"]).unwrap(), ":0");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn redis_check_warns_evicting_policy() {
    let redis = RedisContainer::start_with(RedisServerConfig::MaxMemory {
        bytes: 100 * 1024 * 1024,
        policy: "allkeys-lru".into(),
    })
    .await;
    let findings = check(json!({"url": redis.url(), "stream": "cdc"}), &[]).await;
    let eviction = find(&findings, "eviction");
    assert_eq!(eviction.severity, Severity::Warn, "{eviction:?}");
    assert!(
        eviction.message.contains("allkeys-lru") && eviction.message.contains("noeviction"),
        "{eviction:?}"
    );
    assert_eq!(find(&findings, "connect").severity, Severity::Ok);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn redis_check_fails_wrongtype_static_stream() {
    let redis = RedisContainer::start().await;
    command(redis.port(), &["SET", "cdc", "not a stream"]).unwrap();
    let findings = check(json!({"url": redis.url(), "stream": "cdc"}), &[]).await;
    let stream = find(&findings, "stream");
    assert_eq!(stream.severity, Severity::Fail, "{stream:?}");
    assert!(
        stream.message.contains("string") && stream.message.contains("WRONGTYPE"),
        "{stream:?}"
    );
    // A template that names its keys per change, or a routed stream, is not looked at.
    let findings = check(json!({"url": redis.url(), "stream": "cdc.{table}"}), &[]).await;
    assert_eq!(find(&findings, "stream").severity, Severity::Ok);
    let findings = check(json!({"url": redis.url(), "stream": "cdc"}), &["stream"]).await;
    assert!(find(&findings, "stream").message.contains("route.stream"));
    // An existing stream is fine.
    command(redis.port(), &["XADD", "s1", "*", "f", "v"]).unwrap();
    let findings = check(json!({"url": redis.url(), "stream": "s1"}), &[]).await;
    assert!(find(&findings, "stream").message.contains("is a stream"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn redis_check_fails_wait_aof_local_without_aof() {
    let redis = RedisContainer::start().await;
    let findings = check(
        json!({"url": redis.url(), "stream": "cdc", "wait_aof": {"local": true}}),
        &[],
    )
    .await;
    let persistence = find(&findings, "persistence");
    assert_eq!(persistence.severity, Severity::Fail, "{persistence:?}");
    assert!(
        persistence.message.contains("wait_aof.local"),
        "{persistence:?}"
    );

    let aof = RedisContainer::start_with(RedisServerConfig::Aof).await;
    let findings = check(
        json!({"url": aof.url(), "stream": "cdc", "wait_aof": {"local": true}}),
        &[],
    )
    .await;
    let persistence = find(&findings, "persistence");
    assert_eq!(persistence.severity, Severity::Ok, "{persistence:?}");
    assert!(
        persistence.message.contains("AOF is enabled"),
        "{persistence:?}"
    );
}

/// A user that may not run `CONFIG` (managed services): `eviction` is `Ok` with "unknown".
#[tokio::test]
#[ignore = "needs Docker"]
async fn redis_check_without_config_permission_is_unknown_not_a_failure() {
    let redis = RedisContainer::start_with(RedisServerConfig::Acl {
        user: "walle".into(),
        password: "pw-secret-1".into(),
        allow: "~* +@all -config".into(),
    })
    .await;
    let findings = check(json!({"url": redis.url(), "stream": "cdc"}), &[]).await;
    let eviction = find(&findings, "eviction");
    assert_eq!(eviction.severity, Severity::Ok, "{eviction:?}");
    assert!(eviction.message.contains("unknown"), "{eviction:?}");
    assert!(
        findings.iter().all(|f| f.severity == Severity::Ok),
        "{findings:?}"
    );
    assert!(!format!("{findings:?}").contains("pw-secret-1"));
}

/// A user allowed to `XADD` but not to run `TYPE`: the stream check is `Ok` ("unknown").
#[tokio::test]
#[ignore = "needs Docker"]
async fn redis_check_without_type_permission_is_unknown_not_a_failure() {
    let redis = RedisContainer::start_with(RedisServerConfig::Acl {
        user: "walle".into(),
        password: "pw-secret-1".into(),
        allow: "~* +@all -type".into(),
    })
    .await;
    let findings = check(json!({"url": redis.url(), "stream": "cdc"}), &[]).await;
    let stream = find(&findings, "stream");
    assert_eq!(stream.severity, Severity::Ok, "{stream:?}");
    assert!(stream.message.contains("unknown"), "{stream:?}");
    assert!(
        findings.iter().all(|f| f.severity == Severity::Ok),
        "{findings:?}"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn redis_check_fails_a_wrong_password_without_showing_it() {
    let redis = RedisContainer::start_with(RedisServerConfig::Acl {
        user: "walle".into(),
        password: "pw-secret-1".into(),
        allow: "~* +@all".into(),
    })
    .await;
    let url = format!("redis://walle@127.0.0.1:{}", redis.port());
    let findings = check(
        json!({"url": url, "stream": "cdc", "auth": {"username": "walle", "password": "wrong-pw-9"}}),
        &[],
    )
    .await;
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(findings[0].severity, Severity::Fail);
    assert_eq!(findings[0].check, "connect");
    let shown = format!("{findings:?}");
    assert!(
        !shown.contains("wrong-pw-9") && !shown.contains("pw-secret-1"),
        "{shown}"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn redis_check_cluster_node() {
    let redis = RedisContainer::start_with(RedisServerConfig::Cluster).await;
    let findings = check(
        json!({"url": [redis.url()], "cluster": true, "stream": "cdc"}),
        &[],
    )
    .await;
    let connect = find(&findings, "connect");
    assert_eq!(connect.severity, Severity::Ok, "{connect:?}");
    assert!(connect.message.contains("cluster"), "{connect:?}");
    assert_eq!(find(&findings, "stream").severity, Severity::Ok);
    // `cluster: false` against a cluster node warns; `cluster: true` against a standalone fails.
    let findings = check(json!({"url": redis.url(), "stream": "cdc"}), &[]).await;
    assert_eq!(find(&findings, "connect").severity, Severity::Warn);
    let plain = RedisContainer::start().await;
    let findings = check(
        json!({"url": [plain.url()], "cluster": true, "stream": "cdc"}),
        &[],
    )
    .await;
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(findings[0].severity, Severity::Fail);
    assert!(findings[0].message.contains("standalone"), "{findings:?}");
}

#[tokio::test]
async fn redis_check_unreachable_server_fails_fast() {
    let findings = check(
        json!({"url": "redis://u:pw4321@127.0.0.1:1", "stream": "cdc", "connect_timeout_ms": 500}),
        &[],
    )
    .await;
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(findings[0].severity, Severity::Fail);
    assert!(
        findings[0].message.contains("***@127.0.0.1:1"),
        "{findings:?}"
    );
    assert!(!format!("{findings:?}").contains("pw4321"));
}

#[tokio::test]
async fn redis_check_invalid_config_fails() {
    let findings = check(json!({"url": "ftp://h", "stream": "cdc"}), &[]).await;
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(
        (findings[0].check, findings[0].severity),
        ("connect", Severity::Fail)
    );
}
