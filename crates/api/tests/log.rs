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
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogNamespaces as _, LogStore as _, Offset, WriterLease,
};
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
            enrich: Vec::new(),
            functions: Vec::new(),
            on_failure: "retry".into(),
            backlog: String::new(),
            on_transform_error: "dead".into(),
            initial_snapshot: false,
            selected_tables: None,
        },
        exhausted_skip: false,
        replay_targets: Default::default(),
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
            namespace: None,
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
        backlog: BacklogLimits::default(),
        replay_max_running: 1,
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
    let block = match blocked {
        true => walle_core::emit::BlockMap::from([(
            "main".into(),
            held(&["orders"], &[LimitKind::Messages]),
        )]),
        false => walle_core::emit::BlockMap::new(),
    };
    instances
        .heartbeat(&reader(1, &["main"], block))
        .await
        .unwrap();
    let mut state = ApiState::for_tests_with(
        catalog(grace),
        Stores {
            retention: log.clone(),
            logs: Stores::log_of("main", log.clone()),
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
                namespace: None,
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
        serde_json::json!({
            "pipelines": ["orders"], "reasons": ["max_messages"], "sources": ["main"]
        })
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
    // Every namespace's partitions: the (empty) shared range's two, then the default
    // namespace's two, by logical index.
    let partitions = log["partitions"].as_array().unwrap();
    assert_eq!(partitions.len(), 4);
    assert_eq!(partitions[3]["partition"], 1);
    assert_eq!(partitions[3]["physical"], 3);
    assert_eq!(partitions[3]["namespace"], MemoryLog::DEFAULT_NAMESPACE);
    assert_eq!(partitions[1]["namespace"], "shared");
    assert_eq!(partitions[2]["entries"], 0);
    assert_eq!(partitions[2]["oldest_age_secs"], serde_json::Value::Null);
    assert_eq!(partitions[3]["start"], 0);
    assert_eq!(partitions[3]["end"], 6);
    assert_eq!(partitions[3]["entries"], 6);
    assert_eq!(log["entries"], 6);
    assert_eq!(log["bytes"], partitions[3]["bytes"]);
    assert!(log["bytes"].as_u64().unwrap() > 0);
    assert!(log["oldest_age_secs"].is_f64(), "{log}");
    assert!(log["physical_bytes"].as_u64().unwrap() >= log["bytes"].as_u64().unwrap());
    assert_eq!(
        log["blocked"],
        serde_json::json!({
            "pipelines": ["orders"], "reasons": ["max_messages"], "sources": ["main"]
        })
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

/// A replay's group is listed as a replay, with what it alone holds, and is no orphan whatever
/// was recorded of it; a pipeline's group has no `replay` at all.
#[tokio::test]
async fn log_status_shows_a_replay_group_as_a_replay() {
    let (app, log) = app(None, false).await;
    let group = ConsumerGroup("orders~rp-7".into());
    let lease = ConsumerLease {
        member: "create".into(),
        epoch: 0,
    };
    log.join_at(&group, &lease, 1, Offset(0)).await.unwrap();
    log.mark_orphans(&BTreeSet::from([group.0]), &BTreeSet::new())
        .await
        .unwrap();
    let (status, body) = get(&app, "/api/v1/log").await;
    assert_eq!(status, 200, "{body}");
    let groups = body["groups"].as_array().unwrap();
    let find = |name| groups.iter().find(|g| g["group"] == name).unwrap();
    assert_eq!(find("orders").get("replay"), None);
    let replay = find("orders~rp-7");
    assert_eq!(replay["configured"], true, "its pipeline is");
    assert_eq!(
        replay["replay"],
        // Everything appended is younger than `log.retention.keep`.
        serde_json::json!({
            "id": "rp-7", "pipeline": "orders", "held_entries": 0, "held_bytes": 0
        })
    );
    let orphans = body["orphans"].as_array().unwrap();
    assert_eq!(orphans.len(), 1, "{body}");
    assert_eq!(orphans[0]["group"], "gone");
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
                namespace: None,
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

fn source(id: &str) -> SourceEntry {
    SourceEntry {
        description: SourceDescription {
            id: id.into(),
            connection: "postgres://r@src:5432/app".into(),
            publication: "walle_pub".into(),
            slot: format!("walle_apply_{id}"),
            initial_snapshot: false,
            published_tables: None,
            namespace: None,
        },
    }
}

fn pipeline_on(id: &str, source: &str, limits: BacklogLimits) -> PipelineEntry {
    let mut entry = pipeline(id, limits);
    entry.description.source = source.into();
    entry
}

/// An instance reading `sources`, holding the sources of `blocked` as its readiness reports
/// them; its legacy `blocked` merges them, as a heartbeat writes it.
fn reader(
    id: u128,
    sources: &[&str],
    blocked: walle_core::emit::BlockMap,
) -> walle_core::instances::Instance {
    let mut running = instance(id);
    running.report.readiness.components = sources
        .iter()
        .map(|s| walle_core::health::ComponentStatus {
            name: format!("reader:{s}"),
            ready: true,
            role_state: None,
            degraded: Vec::new(),
        })
        .collect();
    running.report.blocked = Blocked::merge(blocked.values());
    running.report.readiness.blocked = blocked;
    running
}

fn held(pipelines: &[&str], reasons: &[LimitKind]) -> Blocked {
    Blocked {
        pipelines: pipelines.iter().map(|p| (*p).to_owned()).collect(),
        reasons: reasons.to_vec(),
    }
}

/// Three sources over a 2-partition log: `main` (read by `orders`, held by it), `billing`
/// (written, no pipeline) and `idle` (nothing written, no pipeline, held at `log.backlog`).
async fn namespaced_app() -> Router {
    let log = Arc::new(MemoryLog::new(2));
    let view = |id: &str| {
        let log = log.clone();
        let id = walle_core::SourceId::from(id);
        async move { log.open(&id).await.unwrap() }
    };
    let (main, billing, idle) = (
        view("main").await,
        view("billing").await,
        view("idle").await,
    );
    let writer = |source: &str| WriterLease {
        writer: format!("reader:{source}"),
        epoch: 1,
    };
    let changes = |source: &str, n: u64| -> Vec<walle_core::Change> {
        (1..=n)
            .map(|lsn| walle_testkit::change(source, lsn, 1))
            .collect()
    };
    main.append(&writer("main"), 1, changes("main", 6))
        .await
        .unwrap();
    billing
        .append(&writer("billing"), 0, changes("billing", 2))
        .await
        .unwrap();
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    for partition in 0..2 {
        main.join(&ConsumerGroup("orders".into()), &lease, partition)
            .await
            .unwrap();
    }
    let instances = Arc::new(MemoryInstances::new());
    let blocked = walle_core::emit::BlockMap::from([
        ("main".into(), held(&["orders"], &[LimitKind::Messages])),
        ("idle".into(), held(&[], &[LimitKind::Bytes])),
    ]);
    instances
        .heartbeat(&reader(1, &["main", "billing", "idle"], blocked))
        .await
        .unwrap();
    let catalog = Catalog::new(
        vec![source("main"), source("billing"), source("idle")],
        vec![pipeline_on("orders", "main", BacklogLimits::default())],
        b"{}",
    )
    .with_log_settings(LogSettings {
        backlog: BacklogLimits {
            max_messages: None,
            max_bytes: Some(1 << 20),
            max_age: None,
            discard: BacklogDiscard::Old,
        },
        ..LogSettings::default()
    });
    let logs = [("main", main), ("billing", billing), ("idle", idle)]
        .into_iter()
        .map(|(id, view)| (walle_core::SourceId::from(id), view))
        .collect();
    let state = ApiState::for_tests_with(
        catalog,
        Stores {
            retention: log.clone(),
            logs,
            instances,
            ..Stores::memory()
        },
    );
    walle_api::openapi::router(state)
}

/// N12: the log status lists each namespace (the shared range as `shared`) with its partitions
/// by logical index, what it holds and its own block; a namespace no pipeline reads says so,
/// with the `log.backlog` it is held to (N8), and its block names the source.
#[tokio::test]
async fn log_lists_namespaces_and_their_blocks() {
    let app = namespaced_app().await;
    let (status, log) = get(&app, "/api/v1/log").await;
    assert_eq!(status, 200, "{log}");
    let namespaces = log["namespaces"].as_array().unwrap();
    let ids: Vec<&str> = namespaces
        .iter()
        .map(|n| n["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["shared", "main", "billing", "idle"]);
    let ns = |id: &str| namespaces.iter().find(|n| n["id"] == id).unwrap();

    let shared = ns("shared");
    assert_eq!(shared["entries"], 0);
    assert_eq!(shared["size"], 0);
    assert_eq!(shared["oldest"], serde_json::Value::Null);
    assert_eq!(shared["blocked"], serde_json::Value::Null);
    assert_eq!(shared["unconsumed"], serde_json::Value::Null, "{shared}");
    let rows: Vec<(String, u64, u64)> = shared["partitions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                p["namespace"].as_str().unwrap().to_owned(),
                p["partition"].as_u64().unwrap(),
                p["physical"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [("shared".to_owned(), 0, 0), ("shared".to_owned(), 1, 1)]
    );

    let main = ns("main");
    assert_eq!(main["entries"], 6);
    assert!(main["size"].as_u64().unwrap() > 0, "{main}");
    assert!(main["oldest"].is_f64(), "{main}");
    let partition = &main["partitions"][1];
    assert_eq!(
        (
            &partition["namespace"],
            &partition["partition"],
            &partition["end"]
        ),
        (
            &serde_json::json!("main"),
            &serde_json::json!(1),
            &serde_json::json!(6)
        )
    );
    assert!(partition["physical"].as_u64().unwrap() >= 2, "{partition}");
    assert_eq!(
        main["blocked"],
        serde_json::json!({
            "pipelines": ["orders"], "reasons": ["max_messages"], "sources": ["main"]
        })
    );
    assert_eq!(
        main["unconsumed"],
        serde_json::Value::Null,
        "orders reads it"
    );

    // Written, read by nobody: held to `log.backlog`, under it.
    let billing = ns("billing");
    assert_eq!(billing["entries"], 2);
    assert_eq!(billing["blocked"], serde_json::Value::Null);
    assert_eq!(billing["unconsumed"]["state"], "ok", "{billing}");
    assert_eq!(
        billing["unconsumed"]["limits"],
        serde_json::json!({
            "max_messages": null, "max_bytes": 1 << 20, "max_age_secs": null, "discard": "old"
        })
    );
    // Its block has no pipeline: the source says whose it is.
    let idle = ns("idle");
    assert_eq!(
        idle["blocked"],
        serde_json::json!({ "pipelines": [], "reasons": ["max_bytes"], "sources": ["idle"] })
    );
    assert!(idle["unconsumed"].is_object(), "{idle}");

    // The totals are over every namespace, and the flat list has logical indexes.
    assert_eq!(log["entries"], 8);
    assert_eq!(log["partitions"].as_array().unwrap().len(), 8);
    assert_eq!(
        log["blocked"],
        serde_json::json!({
            "pipelines": ["orders"],
            "reasons": ["max_messages", "max_bytes"],
            "sources": ["idle", "main"],
        })
    );
}

/// A source's status shows only its own entry of the readers' block map (N7), not a block of
/// another source.
#[tokio::test]
async fn source_blocked_is_only_its_own() {
    let app = namespaced_app().await;
    let (_, main) = get(&app, "/api/v1/sources/main").await;
    assert_eq!(
        main["blocked"],
        serde_json::json!({
            "pipelines": ["orders"], "reasons": ["max_messages"], "sources": ["main"]
        })
    );
    let (_, billing) = get(&app, "/api/v1/sources/billing").await;
    assert_eq!(billing["blocked"], serde_json::Value::Null, "{billing}");
    let (_, idle) = get(&app, "/api/v1/sources/idle").await;
    assert_eq!(idle["blocked"]["pipelines"], serde_json::json!([]));
    assert_eq!(idle["blocked"]["sources"], serde_json::json!(["idle"]));
}

/// The backlog's shared remainder (N12): what the pipeline still has to read of the range
/// written before namespaces, which drains and never holds the source (N7).
#[tokio::test]
async fn backlog_reports_the_shared_remainder() {
    let shared = (1..=4)
        .map(|lsn| (0, walle_testkit::change("main", lsn, 1)))
        .collect();
    let log = Arc::new(MemoryLog::with_shared(1, shared));
    let main = log.open(&walle_core::SourceId::from("main")).await.unwrap();
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    main.join(&ConsumerGroup("orders".into()), &lease, 0)
        .await
        .unwrap();
    main.append(
        &WriterLease {
            writer: "reader:main".into(),
            epoch: 1,
        },
        0,
        vec![walle_testkit::change("main", 10, 1)],
    )
    .await
    .unwrap();
    let state = ApiState::for_tests_with(
        Catalog::new(
            vec![source("main")],
            vec![pipeline_on("orders", "main", BacklogLimits::default())],
            b"{}",
        ),
        Stores {
            retention: log.clone(),
            logs: Stores::log_of("main", main),
            ..Stores::memory()
        },
    );
    let app = walle_api::openapi::router(state);
    let (status, orders) = get(&app, "/api/v1/pipelines/orders").await;
    assert_eq!(status, 200, "{orders}");
    assert_eq!(orders["backlog"]["changes"], 5);
    assert_eq!(orders["backlog"]["shared_changes"], 4, "{orders}");
    // The lag reads the pipeline's own view: the stream spans both segments.
    assert_eq!(orders["lag"]["changes"], 5, "{orders}");

    let (_, fresh) = get(&namespaced_app().await, "/api/v1/pipelines/orders").await;
    assert_eq!(fresh["backlog"]["shared_changes"], 0);
}

/// A block a heartbeat reports after the log's usage was cached is never shown with that older
/// usage: `GET /log` and a pipeline's backlog re-read the log when the block state changes, so a
/// group reported holding its source is over its limit in the same response. Under an unchanged
/// block state the usage stays cached for `LAG_CACHE`.
#[tokio::test(start_paused = true)]
async fn a_new_block_is_never_shown_with_an_older_backlog() {
    let log = Arc::new(MemoryLog::new(2));
    let instances = Arc::new(MemoryInstances::new());
    instances
        .heartbeat(&reader(1, &["main"], walle_core::emit::BlockMap::new()))
        .await
        .unwrap();
    let state = ApiState::for_tests_with(
        catalog(None),
        Stores {
            retention: log.clone(),
            logs: Stores::log_of("main", log.clone()),
            instances: instances.clone(),
            ..Stores::memory()
        },
    );
    let app = walle_api::openapi::router(state);
    let lease = WriterLease {
        writer: "reader:main".into(),
        epoch: 1,
    };
    let append = |from: i64, n: i64| {
        let log = log.clone();
        let lease = lease.clone();
        async move {
            let batch = (from..from + n)
                .map(|lsn| walle_testkit::change("main", u64::try_from(lsn).unwrap(), 1))
                .collect();
            log.append(&lease, 1, batch).await.unwrap();
        }
    };
    let orders = |log: &serde_json::Value| {
        log["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["group"] == "orders")
            .unwrap_or_else(|| panic!("orders in {log}"))["entries"]
            .as_u64()
            .unwrap()
    };

    // `orders` (max_messages 5, block) under its limit: 2 behind, cached by both reads.
    append(1, 2).await;
    commit(&log, "orders", 1, 0).await;
    let (_, before) = get(&app, "/api/v1/log").await;
    assert_eq!(orders(&before), 2, "{before}");
    assert_eq!(before["blocked"], serde_json::Value::Null, "{before}");
    let (_, pipeline) = get(&app, "/api/v1/pipelines/orders").await;
    assert_eq!(pipeline["backlog"]["changes"], 2, "{pipeline}");

    // 4 more land, and the janitor holds `main` for them before the cache expires.
    append(3, 4).await;
    let block = walle_core::emit::BlockMap::from([(
        "main".into(),
        held(&["orders"], &[LimitKind::Messages]),
    )]);
    instances
        .heartbeat(&reader(1, &["main"], block))
        .await
        .unwrap();
    tokio::time::advance(Duration::from_millis(100)).await;
    let (_, held_log) = get(&app, "/api/v1/log").await;
    assert_eq!(
        held_log["blocked"]["pipelines"],
        serde_json::json!(["orders"]),
        "{held_log}"
    );
    assert_eq!(orders(&held_log), 6, "the block's backlog: {held_log}");
    let (_, pipeline) = get(&app, "/api/v1/pipelines/orders").await;
    assert_eq!(pipeline["backlog"]["changes"], 6, "{pipeline}");
    assert_eq!(pipeline["backlog"]["state"], "blocking", "{pipeline}");

    // The block unchanged: the usage stays cached.
    append(7, 1).await;
    tokio::time::advance(Duration::from_millis(100)).await;
    let (_, cached) = get(&app, "/api/v1/log").await;
    assert_eq!(orders(&cached), 6, "cached: {cached}");
}
