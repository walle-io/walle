//! `GET /api/v1/sources` and `/api/v1/pipelines`, through the shipped router, on memory stores.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode};
use tower::ServiceExt as _;
use walle_api::catalog::{
    Catalog, PipelineDescription, PipelineEntry, ReplayTarget, SourceDescription, SourceEntry,
};
use walle_api::state::{ApiState, Stores};
use walle_core::health::ComponentStatus;
use walle_core::instances::InstanceRegistry as _;
use walle_core::log::{LogStore as _, Offset, WriterLease};
use walle_core::parking::{NewParked, ParkedStatus, ParkingStore as _};
use walle_testkit::instances_conformance::instance;
use walle_testkit::{MemoryInstances, MemoryLog, MemoryParking};

fn pipeline(id: &str) -> PipelineEntry {
    PipelineEntry {
        description: PipelineDescription {
            id: id.into(),
            source: "main".into(),
            sink_kind: "webhook".into(),
            delivery: "at_least_once".into(),
            tables_include: Some(vec!["public.orders".into()]),
            tables_exclude: vec!["public.secrets".into()],
            ops: vec!["insert".into(), "update".into()],
            filter: Some("after.total > 0".into()),
            route: BTreeMap::from([("big".into(), "after.total > 100".into())]),
            columns: vec!["public.orders: exclude card".into()],
            enrich: Vec::new(),
            functions: Vec::new(),
            on_failure: "retry 1s..10m".into(),
            backlog: "max_bytes 10.0 GiB (default)".into(),
            on_transform_error: "dead".into(),
            initial_snapshot: false,
            selected_tables: None,
        },
        exhausted_skip: false,
        replay_targets: Default::default(),
        limits: walle_core::retention::BacklogLimits::default(),
        transform: Arc::new(walle_transform::Transform::identity()),
    }
}

fn catalog() -> Catalog {
    let source = SourceEntry {
        description: SourceDescription {
            id: "main".into(),
            connection: "postgres://r@src:5432/app".into(),
            publication: "walle_pub".into(),
            slot: "walle_apply_main".into(),
            initial_snapshot: true,
            published_tables: None,
            namespace: None,
        },
    };
    let mut orders = pipeline("orders");
    orders.replay_targets = [("warehouse", "kafka"), ("archive", "stdout")]
        .into_iter()
        .map(|(name, kind)| {
            let target = ReplayTarget {
                kind: kind.into(),
                delivery: "exactly_once".into(),
                routed_by: Vec::new(),
            };
            (name.into(), target)
        })
        .collect();
    Catalog::new(vec![source], vec![orders, pipeline("audit-log")], b"{}")
}

/// The router over memory stores: 2 log partitions, 5 changes in partition 1, one dead entry
/// of `orders`, and one instance running `reader:main` and both workers, `audit-log`'s not
/// ready.
async fn app() -> Router {
    let log = Arc::new(MemoryLog::new(2));
    let lease = WriterLease {
        writer: "reader:main".into(),
        epoch: 1,
    };
    let batch = (1..=5)
        .map(|n| walle_testkit::change("main", n, 1))
        .collect();
    log.append(&lease, 1, batch).await.unwrap();
    let parking = Arc::new(MemoryParking::new());
    parking
        .park(
            "orders",
            vec![NewParked {
                partition: 1,
                log_offset: Offset(0),
                group_key: bytes::Bytes::from_static(b"k"),
                change: walle_testkit::change("main", 1, 1),
                status: ParkedStatus::Dead,
                attempts: 3,
                next_attempt_at: None,
                last_error: Some("boom".into()),
                error_info: Default::default(),
            }],
            1,
            None,
        )
        .await
        .unwrap();
    let instances = Arc::new(MemoryInstances::new());
    let mut running = instance(1);
    running.report.readiness.components = vec![
        ComponentStatus {
            name: "reader:main".into(),
            ready: true,
            role_state: None,
            degraded: Vec::new(),
        },
        ComponentStatus {
            name: "worker:orders".into(),
            ready: true,
            role_state: None,
            degraded: Vec::new(),
        },
        ComponentStatus {
            name: "worker:audit-log".into(),
            ready: false,
            role_state: None,
            degraded: Vec::new(),
        },
    ];
    instances.heartbeat(&running).await.unwrap();
    let state = ApiState::for_tests_with(
        catalog(),
        Stores {
            retention: log.clone(),
            logs: Stores::log_of("main", log),
            parking,
            instances,
            ..Stores::memory()
        },
    );
    walle_api::trace::layers(
        walle_api::openapi::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    )
}

async fn get(app: &Router, path: &str) -> (StatusCode, String, serde_json::Value) {
    let mut request = Request::builder()
        .uri(path)
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
    request.extensions_mut().insert(ConnectInfo(peer));
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let content_type = response.headers()["content-type"]
        .to_str()
        .unwrap()
        .to_owned();
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, content_type, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn pipelines_list_and_get() {
    let app = app().await;
    let (status, _, listed) = get(&app, "/api/v1/pipelines").await;
    assert_eq!(status, 200, "{listed}");
    let ids: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["orders", "audit-log"]);
    assert_eq!(listed[1]["state"], "degraded");
    // By name, with no config values; a pipeline without targets has an empty list.
    assert_eq!(
        listed[0]["replay_targets"],
        serde_json::json!([
            { "name": "archive", "kind": "stdout", "delivery": "exactly_once", "routed_by": [] },
            { "name": "warehouse", "kind": "kafka", "delivery": "exactly_once", "routed_by": [] },
        ])
    );
    assert_eq!(listed[1]["replay_targets"], serde_json::json!([]));

    let (status, _, orders) = get(&app, "/api/v1/pipelines/orders").await;
    assert_eq!(status, 200, "{orders}");
    assert_eq!(orders, listed[0]);
    assert_eq!(orders["source"], "main");
    assert_eq!(
        orders["sink"],
        serde_json::json!({ "kind": "webhook", "delivery": "at_least_once" })
    );
    assert_eq!(
        orders["tables"],
        serde_json::json!({ "include": ["public.orders"], "exclude": ["public.secrets"] })
    );
    assert_eq!(orders["ops"], serde_json::json!(["insert", "update"]));
    assert_eq!(orders["filter"], "after.total > 0");
    assert_eq!(orders["route"]["big"], "after.total > 100");
    assert_eq!(orders["columns"][0], "public.orders: exclude card");
    assert_eq!(orders["on_failure"], "retry 1s..10m");
    assert_eq!(orders["state"], "running");
    assert_eq!(orders["workers"][0]["hostname"], "host-1");
    assert_eq!(orders["workers"][0]["instance"], instance(1).id.to_string());
    assert_eq!(orders["workers"][0]["ready"], true);
    assert_eq!(
        orders["lag"],
        serde_json::json!({
            "changes": 5,
            "partitions": [
                { "partition": 0, "end": 0, "committed": 0 },
                { "partition": 1, "end": 5, "committed": 0 },
            ],
        })
    );
    assert_eq!(orders["parked"]["dead"]["messages"], 1);
    assert!(orders["parked"]["dead"]["bytes"].as_u64().unwrap() > 0);
    assert_eq!(orders["parked"]["retrying"]["messages"], 0);
    // The sampler is not running, so no rate is known yet.
    assert_eq!(
        orders["rates"],
        serde_json::json!({
            "delivered_per_sec": null,
            "failed_per_sec": null,
            "filtered_per_sec": null,
            "parked_per_sec": null,
        })
    );
    assert_eq!(
        orders["paused"],
        serde_json::json!({
            "requested": false,
            "reason": null,
            "changed_by": null,
            "changed_at": null,
            "observed": [{ "instance": instance(1).id.to_string(), "hostname": "host-1", "paused": false }],
            "backlog": { "changes": 5, "ingest_per_sec": null },
            "warnings": [],
        })
    );

    let (status, _, sources) = get(&app, "/api/v1/sources").await;
    assert_eq!(status, 200, "{sources}");
    let (status, _, main) = get(&app, "/api/v1/sources/main").await;
    assert_eq!(status, 200, "{main}");
    assert_eq!(sources, serde_json::json!([main.clone()]));
    assert_eq!(main["publication"], "walle_pub");
    assert_eq!(main["slot"], "walle_apply_main");
    assert_eq!(main["connection"], "postgres://r@src:5432/app");
    assert_eq!(main["initial_snapshot"], true);
    assert_eq!(main["readers"][0]["ready"], true);
    assert_eq!(main["slot_stats"]["lag_bytes"], 4096);
    assert_eq!(main["slot_stats"]["wal_status"], "reserved");
    assert_eq!(main["rates"]["changes_per_sec"], serde_json::Value::Null);
}

#[tokio::test]
async fn unknown_pipeline_is_404_problem() {
    let app = app().await;
    for (path, detail, kind) in [
        (
            "/api/v1/pipelines/nope",
            r#"pipeline "nope" not found"#,
            "pipeline",
        ),
        (
            "/api/v1/sources/nope",
            r#"source "nope" not found"#,
            "source",
        ),
    ] {
        let (status, content_type, body) = get(&app, path).await;
        assert_eq!(status, 404, "{path}: {body}");
        assert_eq!(content_type, "application/problem+json", "{path}");
        assert_eq!(body["status"], 404, "{path}: {body}");
        assert_eq!(body["detail"], detail, "{path}: {body}");
        assert_eq!(body["kind"], kind, "{path}: {body}");
        assert_eq!(body["id"], "nope", "{path}: {body}");
    }
}

#[tokio::test]
async fn managed_by_yaml_on_every_resource() {
    let app = app().await;
    let mut resources = Vec::new();
    for path in ["/api/v1/sources", "/api/v1/pipelines"] {
        let (status, _, listed) = get(&app, path).await;
        assert_eq!(status, 200, "{path}: {listed}");
        for resource in listed.as_array().unwrap() {
            let id = resource["id"].as_str().unwrap();
            let (status, _, one) = get(&app, &format!("{path}/{id}")).await;
            assert_eq!(status, 200, "{path}/{id}: {one}");
            resources.push(one);
            resources.push(resource.clone());
        }
    }
    assert_eq!(resources.len(), 2 * 3);
    for resource in resources {
        assert_eq!(resource["managed_by"], "yaml", "{resource}");
    }
}
