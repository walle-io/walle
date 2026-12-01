//! `GET /api/v1/log`, `PipelineStatus.backlog`, `SourceStatus.blocked` and
//! `GET /api/v1/pipelines/{id}/discards`, through the shipped router, on memory stores.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode};
use tower::ServiceExt as _;
use walle_api::auth::{AuthChain, AuthOutcome, Authenticator, Principal, PrincipalKind};
use walle_api::catalog::{
    Catalog, LogSettings, PipelineDescription, PipelineEntry, SourceDescription, SourceEntry,
};
use walle_api::state::{ApiState, Stores};
use walle_core::emit::Blocked;
use walle_core::instances::InstanceRegistry as _;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore as _, Offset, WriterLease};
use walle_core::retention::{
    BacklogDiscard, BacklogLimits, Discard, DiscardKind, FloorRaise, LimitKind, LogRetention as _,
};
use walle_testkit::instances_conformance::instance;
use walle_testkit::{MemoryInstances, MemoryLog};

fn pipeline(id: &str, limits: BacklogLimits) -> PipelineEntry {
    PipelineEntry {
        description: PipelineDescription {
            id: id.into(),
            source: "main".into(),
            sink_kind: "webhook".into(),
            delivery: "at_least_once".into(),
            tables_include: None,
            tables_exclude: Vec::new(),
            ops: vec!["insert".into()],
            filter: None,
            route: BTreeMap::new(),
            columns: Vec::new(),
            on_failure: "retry".into(),
            backlog: String::new(),
            on_transform_error: "dead".into(),
            initial_snapshot: false,
            selected_tables: None,
        },
        exhausted_skip: false,
        limits,
        transform: Arc::new(walle_transform::Transform::identity()),
    }
}

fn catalog(grace: Option<Duration>) -> Catalog {
    let source = SourceEntry {
        description: SourceDescription {
            id: "main".into(),
            connection: "postgres://r@src:5432/app".into(),
            publication: "walle_pub".into(),
            slot: "walle_apply_main".into(),
            initial_snapshot: false,
            published_tables: None,
        },
    };
    let blocking = BacklogLimits {
        max_messages: Some(5),
        max_bytes: Some(1 << 30),
        max_age: None,
        discard: BacklogDiscard::Block,
    };
    let old = BacklogLimits {
        max_messages: None,
        max_bytes: None,
        max_age: Some(Duration::from_secs(3600)),
        discard: BacklogDiscard::Old,
    };
    let at_limit = BacklogLimits {
        max_messages: Some(3),
        max_bytes: None,
        max_age: None,
        discard: BacklogDiscard::Old,
    };
    Catalog::new(
        vec![source],
        vec![
            pipeline("orders", blocking),
            pipeline("audit-log", old),
            pipeline("metrics", at_limit),
        ],
        b"{}",
    )
    .with_log_settings(LogSettings {
        keep: Duration::from_secs(600),
        interval: Duration::from_secs(30),
        orphan_grace: grace,
    })
}

async fn commit(log: &MemoryLog, group: &str, partition: u32, next: u64) {
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    log.commit(
        &ConsumerGroup(group.into()),
        &lease,
        partition,
        Offset(next),
    )
    .await
    .unwrap();
}

/// 2 partitions with 6 changes in partition 1; `orders` has consumed 1 of them, `audit-log` 0,
/// `metrics` 2, and the group `gone` is orphaned. One running instance reads `main` and is
/// blocked by `orders`.
async fn app(grace: Option<Duration>, blocked: bool) -> (Router, Arc<MemoryLog>) {
    app_as(grace, blocked, None).await
}

/// [`app`], authenticating every request with `auth` when it is set.
async fn app_as(
    grace: Option<Duration>,
    blocked: bool,
    auth: Option<Arc<AuthChain>>,
) -> (Router, Arc<MemoryLog>) {
    let log = Arc::new(MemoryLog::new(2));
    let lease = WriterLease {
        writer: "reader:main".into(),
        epoch: 1,
    };
    let batch = (1..=6)
        .map(|n| walle_testkit::change("main", n, 1))
        .collect();
    log.append(&lease, 1, batch).await.unwrap();
    commit(&log, "orders", 1, 1).await;
    commit(&log, "audit-log", 1, 0).await;
    commit(&log, "gone", 1, 2).await;
    commit(&log, "metrics", 1, 2).await;
    log.mark_orphans(&BTreeSet::from(["gone".to_owned()]), &BTreeSet::new())
        .await
        .unwrap();
    let instances = Arc::new(MemoryInstances::new());
    let mut running = instance(1);
    running.report.blocked = blocked.then(|| Blocked {
        pipelines: vec!["orders".into()],
        reasons: vec![LimitKind::Messages],
    });
    instances.heartbeat(&running).await.unwrap();
    let mut state = ApiState::for_tests_with(
        catalog(grace),
        Stores {
            retention: log.clone(),
            log: log.clone(),
            instances,
            ..Stores::memory()
        },
    );
    if let Some(auth) = auth {
        state.auth = auth;
    }
    let router = walle_api::trace::layers(
        walle_api::openapi::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    );
    (router, log)
}

async fn get(app: &Router, path: &str) -> (StatusCode, serde_json::Value) {
    let mut request = Request::builder()
        .uri(path)
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
    request.extensions_mut().insert(ConnectInfo(peer));
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn pipeline_status_reports_backlog_and_limits() {
    let (app, log) = app(Some(Duration::from_secs(60)), false).await;
    // What a worker skipped counts, what the janitor raised does not.
    for (kind, entries) in [(DiscardKind::Skipped, 3), (DiscardKind::FloorRaised, 4)] {
        log.record_skip(
            &Discard {
                pipeline: "audit-log".into(),
                partition: 1,
                from: Offset(0),
                to: Offset(entries),
                entries,
                kind,
                reason: LimitKind::Age,
                at: 0,
            },
            None,
        )
        .await
        .unwrap();
    }
    let (status, orders) = get(&app, "/api/v1/pipelines/orders").await;
    assert_eq!(status, 200, "{orders}");
    let backlog = &orders["backlog"];
    assert_eq!(backlog["changes"], 5, "6 entries, 1 committed");
    assert!(backlog["bytes"].as_u64().unwrap() > 0, "{backlog}");
    assert!(backlog["oldest_age_secs"].is_f64(), "{backlog}");
    assert_eq!(
        backlog["limits"],
        serde_json::json!({
            "max_messages": 5,
            "max_bytes": 1u64 << 30,
            "max_age_secs": null,
            "discard": "block",
        })
    );
    assert_eq!(
        backlog["state"], "blocking",
        "5 entries reach max_messages 5"
    );
    assert_eq!(backlog["discarded"], 0);

    let (_, audit) = get(&app, "/api/v1/pipelines/audit-log").await;
    assert_eq!(audit["backlog"]["changes"], 6);
    assert_eq!(audit["backlog"]["state"], "ok", "1 h max_age is far away");
    assert_eq!(audit["backlog"]["limits"]["max_age_secs"], 3600);
    assert_eq!(audit["backlog"]["limits"]["discard"], "old");
    assert_eq!(audit["backlog"]["discarded"], 3, "only the skipped range");
}

#[tokio::test]
async fn source_reports_the_block_of_its_readers() {
    let (blocked, _) = app(None, true).await;
    let (_, source) = get(&blocked, "/api/v1/sources/main").await;
    assert_eq!(
        source["blocked"],
        serde_json::json!({ "pipelines": ["orders"], "reasons": ["max_messages"] })
    );
    let (free, _) = app(None, false).await;
    let (_, source) = get(&free, "/api/v1/sources/main").await;
    assert_eq!(source["blocked"], serde_json::Value::Null);
}

#[tokio::test]
async fn log_status_lists_partitions_orphans_and_block() {
    let (app, _) = app(Some(Duration::from_secs(60)), true).await;
    let (status, log) = get(&app, "/api/v1/log").await;
    assert_eq!(status, 200, "{log}");
    let partitions = log["partitions"].as_array().unwrap();
    assert_eq!(partitions.len(), 2);
    assert_eq!(partitions[0]["entries"], 0);
    assert_eq!(partitions[0]["oldest_age_secs"], serde_json::Value::Null);
    assert_eq!(partitions[1]["start"], 0);
    assert_eq!(partitions[1]["end"], 6);
    assert_eq!(partitions[1]["entries"], 6);
    assert_eq!(log["entries"], 6);
    assert_eq!(log["bytes"], partitions[1]["bytes"]);
    assert!(log["bytes"].as_u64().unwrap() > 0);
    assert!(log["oldest_age_secs"].is_f64(), "{log}");
    assert!(log["physical_bytes"].as_u64().unwrap() >= log["bytes"].as_u64().unwrap());
    assert_eq!(
        log["blocked"],
        serde_json::json!({ "pipelines": ["orders"], "reasons": ["max_messages"] })
    );
    assert_eq!(
        log["retention"],
        serde_json::json!({ "keep_secs": 600, "interval_secs": 30 })
    );

    // Every group with its backlog; `gone` is in no config.
    let groups: Vec<(String, u64, bool)> = log["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| {
            (
                g["group"].as_str().unwrap().to_owned(),
                g["entries"].as_u64().unwrap(),
                g["configured"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        groups,
        [
            ("audit-log".to_owned(), 6, true),
            ("gone".to_owned(), 4, false),
            ("metrics".to_owned(), 4, true),
            ("orders".to_owned(), 5, true),
        ]
    );
    assert!(log["groups"][1]["oldest_age_secs"].is_f64(), "{log}");

    let orphans = log["orphans"].as_array().unwrap();
    assert_eq!(orphans.len(), 1, "{log}");
    assert_eq!(orphans[0]["group"], "gone");
    assert_eq!(orphans[0]["entries"], 4, "6 entries, 2 committed");
    assert!(orphans[0]["bytes"].as_u64().unwrap() > 0);
    let seen = humantime::parse_rfc3339(orphans[0]["first_seen"].as_str().unwrap()).unwrap();
    let forget = humantime::parse_rfc3339(orphans[0]["forget_at"].as_str().unwrap()).unwrap();
    assert_eq!(
        forget.duration_since(seen).unwrap(),
        Duration::from_secs(60)
    );
}

#[tokio::test]
async fn log_status_has_no_forget_time_without_a_grace_and_no_block_when_free() {
    let (app, _) = app(None, false).await;
    let (_, log) = get(&app, "/api/v1/log").await;
    assert_eq!(log["orphans"][0]["forget_at"], serde_json::Value::Null);
    assert_eq!(log["blocked"], serde_json::Value::Null);
}

#[tokio::test]
async fn discards_page_by_seq() {
    let (app, log) = app(None, false).await;
    for n in 0..3u64 {
        log.record_skip(
            &Discard {
                pipeline: "orders".into(),
                partition: 1,
                from: Offset(n * 2),
                to: Offset(n * 2 + 2),
                entries: 2,
                kind: DiscardKind::Skipped,
                reason: LimitKind::Bytes,
                at: 0,
            },
            None,
        )
        .await
        .unwrap();
    }
    log.raise_floors(
        "audit-log",
        &[FloorRaise {
            group: "audit-log".into(),
            partition: 1,
            to: Offset(3),
            reason: LimitKind::Age,
        }],
    )
    .await
    .unwrap();

    let (status, first) = get(&app, "/api/v1/pipelines/orders/discards?limit=2").await;
    assert_eq!(status, 200, "{first}");
    let first = first.as_array().unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(first[0]["from"], 0);
    assert_eq!(first[0]["to"], 2);
    assert_eq!(first[0]["entries"], 2);
    assert_eq!(first[0]["kind"], "skipped");
    assert_eq!(first[0]["reason"], "max_bytes");
    assert_eq!(first[0]["partition"], 1);
    assert!(first[0]["at"].as_str().unwrap().ends_with('Z'));
    let last = first[1]["seq"].as_i64().unwrap();
    assert!(last > first[0]["seq"].as_i64().unwrap());

    let (_, rest) = get(
        &app,
        &format!("/api/v1/pipelines/orders/discards?after={last}"),
    )
    .await;
    let rest = rest.as_array().unwrap();
    assert_eq!(rest.len(), 1, "only the third one is after");
    assert_eq!(rest[0]["from"], 4);

    // Another pipeline's discards are its own.
    let (_, other) = get(&app, "/api/v1/pipelines/audit-log/discards").await;
    assert_eq!(other.as_array().unwrap().len(), 1);
    assert_eq!(other[0]["kind"], "floor_raised");
    assert_eq!(other[0]["reason"], "max_age");

    let (status, _) = get(&app, "/api/v1/pipelines/orders/discards?limit=501").await;
    assert_eq!(status, 400);
    let (status, _) = get(&app, "/api/v1/pipelines/orders/discards?limit=0").await;
    assert_eq!(status, 400);
    let (status, _) = get(&app, "/api/v1/pipelines/nope/discards").await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn discard_old_pipeline_at_its_limit_is_discarding() {
    let (app, _) = app(None, false).await;
    let (status, metrics) = get(&app, "/api/v1/pipelines/metrics").await;
    assert_eq!(status, 200, "{metrics}");
    assert_eq!(metrics["backlog"]["changes"], 4, "6 entries, 2 committed");
    assert_eq!(metrics["backlog"]["limits"]["discard"], "old");
    assert_eq!(
        metrics["backlog"]["state"], "discarding",
        "4 entries over max_messages 3"
    );
}

/// Authenticates every request as a principal with no role, so no action is allowed.
struct NoRole;

#[async_trait::async_trait]
impl Authenticator for NoRole {
    fn name(&self) -> &'static str {
        "no_role"
    }

    async fn authenticate(
        &self,
        _parts: &axum::http::request::Parts,
        _peer: SocketAddr,
    ) -> AuthOutcome {
        AuthOutcome::Authenticated(Principal {
            subject: "someone".into(),
            kind: PrincipalKind::Proxy,
            role: None,
            permissions: BTreeSet::new(),
            groups: Vec::new(),
            session: None,
        })
    }
}

/// Without `read_status` the log status is refused, and without `read_dlq` the discards are.
#[tokio::test]
async fn log_routes_need_their_actions() {
    let auth = Arc::new(AuthChain::new(vec![Arc::new(NoRole)]));
    let (app, _) = app_as(None, false, Some(auth)).await;
    for (path, action) in [
        ("/api/v1/log", "read_status"),
        ("/api/v1/pipelines/orders/discards", "read_dlq"),
    ] {
        let (status, body) = get(&app, path).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {body}");
        assert!(
            body["detail"].as_str().unwrap().contains(action),
            "{path}: {body}"
        );
    }
}
