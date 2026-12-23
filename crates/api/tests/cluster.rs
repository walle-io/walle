//! `GET /api/v1/cluster` and the cluster fields of the source and pipeline status, through the
//! shipped router, on memory stores.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode};
use tower::ServiceExt as _;
use walle_api::catalog::{
    Catalog, PipelineDescription, PipelineEntry, SourceDescription, SourceEntry,
};
use walle_api::cluster::ClusterSource;
use walle_api::state::{ApiState, Stores};
use walle_core::cluster::{ClusterMode, LeaseName, LeaseStore as _, MemberId, Membership};
use walle_core::instances::{ClusterReport, InstanceRegistry as _};
use walle_testkit::instances_conformance::instance;
use walle_testkit::{MemoryInstances, MemoryLeases, MemoryLog};

const TTL: Duration = Duration::from_secs(30);

fn catalog() -> Catalog {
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
    let pipeline = PipelineEntry {
        description: PipelineDescription {
            id: "orders".into(),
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
            backlog: "default".into(),
            on_transform_error: "dead".into(),
            initial_snapshot: false,
            selected_tables: None,
        },
        exhausted_skip: false,
        replay_targets: Default::default(),
        limits: walle_core::retention::BacklogLimits::default(),
        transform: Arc::new(walle_transform::Transform::identity()),
    };
    Catalog::new(vec![source], vec![pipeline], b"{}")
}

fn router(state: ApiState) -> Router {
    walle_api::trace::layers(
        walle_api::openapi::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    )
}

/// A single-mode API: no cluster source.
fn single() -> Router {
    router(ApiState::for_tests_with(catalog(), Stores::memory()))
}

/// Two members (1 leads `main`, holds partition 0 of `orders` which is halted; 2 is a standby
/// and holds partition 1), partition 2 is held by nobody (a released lease), and the log has
/// 4 partitions so partition 3 has no lease row at all.
async fn distributed() -> (Router, [u64; 2]) {
    let leases = Arc::new(MemoryLeases::new());
    let instances = Arc::new(MemoryInstances::new());
    let (one, two) = (instance(1), instance(2));
    let (m1, m2) = (MemberId(one.id), MemberId(two.id));
    let memberships = |item: &str| {
        vec![
            Membership {
                scope: "readers".into(),
                items: vec!["main".into()],
                digest: "d".into(),
            },
            Membership {
                scope: "workers:orders".into(),
                items: vec![item.into()],
                digest: "d".into(),
            },
        ]
    };
    leases
        .renew(&m1, &[], &memberships("0"), TTL)
        .await
        .unwrap();
    leases
        .renew(&m2, &[], &memberships("1"), TTL)
        .await
        .unwrap();
    let reader = LeaseName::Reader {
        source: "main".into(),
    };
    let part = |partition| LeaseName::Partition {
        pipeline: "orders".into(),
        partition,
    };
    leases
        .try_acquire(&m1, &reader, TTL)
        .await
        .unwrap()
        .unwrap();
    let grant0 = leases
        .try_acquire(&m1, &part(0), TTL)
        .await
        .unwrap()
        .unwrap();
    let grant = leases
        .try_acquire(&m2, &part(1), TTL)
        .await
        .unwrap()
        .unwrap();
    let released = leases
        .try_acquire(&m2, &part(2), TTL)
        .await
        .unwrap()
        .unwrap();
    leases.release(&m2, &part(2), released.epoch).await.unwrap();

    let mut leader = one;
    leader.report.cluster = Some(ClusterReport {
        mode: ClusterMode::Distributed,
        leads: vec!["main".into()],
        partitions: BTreeMap::from([("orders".into(), vec![0])]),
        halted_sources: BTreeMap::from([("main".into(), "slot lost".into())]),
        halted_partitions: BTreeMap::from([(
            "orders".into(),
            BTreeMap::from([(0, "sink diverged".into())]),
        )]),
    });
    let mut standby = two;
    standby.report.cluster = Some(ClusterReport {
        mode: ClusterMode::Distributed,
        partitions: BTreeMap::from([("orders".into(), vec![1])]),
        ..ClusterReport::default()
    });
    instances.heartbeat(&leader).await.unwrap();
    instances.heartbeat(&standby).await.unwrap();
    let log = Arc::new(MemoryLog::new(4));
    let cluster: Arc<dyn ClusterSource> = leases;
    let app = router(ApiState::for_tests_with(
        catalog(),
        Stores {
            retention: log.clone(),
            logs: Stores::log_of("main", log),
            instances,
            cluster: Some(cluster),
            ..Stores::memory()
        },
    ));
    (app, [grant0.epoch, grant.epoch])
}

/// One reader lease and one partition lease held by instance 1 and both expired (the clock moved
/// past their ttl) without anyone taking them: the rows still name a holder.
async fn expired() -> Router {
    let now = Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_000_000_000));
    let clock = now.clone();
    let leases = Arc::new(MemoryLeases::with_clock(Arc::new(move || {
        clock.load(std::sync::atomic::Ordering::SeqCst)
    })));
    let instances = Arc::new(MemoryInstances::new());
    let one = instance(1);
    let m1 = MemberId(one.id);
    let reader = LeaseName::Reader {
        source: "main".into(),
    };
    let part = LeaseName::Partition {
        pipeline: "orders".into(),
        partition: 0,
    };
    leases
        .try_acquire(&m1, &reader, TTL)
        .await
        .unwrap()
        .unwrap();
    leases.try_acquire(&m1, &part, TTL).await.unwrap().unwrap();
    now.fetch_add(
        i64::try_from((TTL * 2).as_micros()).unwrap(),
        std::sync::atomic::Ordering::SeqCst,
    );
    instances.heartbeat(&one).await.unwrap();
    let log = Arc::new(MemoryLog::new(1));
    let cluster: Arc<dyn ClusterSource> = leases;
    router(ApiState::for_tests_with(
        catalog(),
        Stores {
            retention: log.clone(),
            logs: Stores::log_of("main", log),
            instances,
            cluster: Some(cluster),
            ..Stores::memory()
        },
    ))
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
async fn cluster_single_mode_is_empty() {
    let (status, body) = get(&single(), "/api/v1/cluster").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body,
        serde_json::json!({ "mode": "single", "members": [], "leases": [] })
    );
}

#[tokio::test]
async fn cluster_lists_members_and_leases() {
    let (status, body) = get(&distributed().await.0, "/api/v1/cluster").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["mode"], "distributed");
    let members = body["members"].as_array().unwrap();
    // 2 members x 2 scopes, by scope then member.
    assert_eq!(members.len(), 4, "{body}");
    assert_eq!(members[0]["scope"], "readers");
    assert_eq!(members[0]["instance"], instance(1).id.to_string());
    assert_eq!(members[0]["hostname"], "host-1");
    assert_eq!(members[0]["roles"], serde_json::json!(["reader", "worker"]));
    assert_eq!(members[0]["digest"], "d");
    let expires = members[0]["expires_in_ms"].as_i64().unwrap();
    assert!((20_000..=30_000).contains(&expires), "{expires}");
    assert!(members[0]["joined_at"].as_str().unwrap().ends_with('Z'));

    let leases = body["leases"].as_array().unwrap();
    let by_name = |name: &str| leases.iter().find(|l| l["name"] == name).unwrap();
    let reader = by_name("reader:main");
    assert_eq!(reader["kind"], "reader");
    assert_eq!(reader["source"], "main");
    assert_eq!(reader["holder"], instance(1).id.to_string());
    assert_eq!(reader["hostname"], "host-1");
    assert!(reader["epoch"].as_u64().unwrap() > 0);
    assert!(reader["expires_in_ms"].as_i64().unwrap() > 0);
    let p1 = by_name("partition:orders:1");
    assert_eq!(p1["kind"], "partition");
    assert_eq!(p1["pipeline"], "orders");
    assert_eq!(p1["partition"], 1);
    assert_eq!(p1["holder"], instance(2).id.to_string());
    // Released: no holder, expired.
    let p2 = by_name("partition:orders:2");
    assert!(p2["holder"].is_null(), "{p2}");
    assert!(p2["expires_in_ms"].as_i64().unwrap() <= 0, "{p2}");
}

#[tokio::test]
async fn source_status_has_leader() {
    let (status, listed) = get(&distributed().await.0, "/api/v1/sources/main").await;
    assert_eq!(status, 200, "{listed}");
    let leader = &listed["leader"];
    assert_eq!(leader["instance"], instance(1).id.to_string());
    assert_eq!(leader["hostname"], "host-1");
    assert!(leader["since"].as_str().unwrap().ends_with('Z'));
    assert!(leader["epoch"].as_u64().unwrap() > 0);
    assert_eq!(leader["halted"], "slot lost");
    assert_eq!(
        listed["standbys"],
        serde_json::json!([{ "instance": instance(2).id.to_string(), "hostname": "host-2" }])
    );
}

#[tokio::test]
async fn pipeline_status_has_assignment() {
    let (app, epochs) = distributed().await;
    let (status, orders) = get(&app, "/api/v1/pipelines/orders").await;
    assert_eq!(status, 200, "{orders}");
    let assignment = orders["assignment"].as_array().unwrap();
    assert_eq!(assignment.len(), 4, "{orders}");
    assert_eq!(assignment[0]["partition"], 0);
    assert_eq!(assignment[0]["instance"], instance(1).id.to_string());
    assert_eq!(assignment[0]["hostname"], "host-1");
    assert_eq!(assignment[0]["epoch"], epochs[0]);
    assert_eq!(assignment[0]["halted"], "sink diverged");
    assert_eq!(assignment[1]["instance"], instance(2).id.to_string());
    assert_eq!(assignment[1]["epoch"], epochs[1]);
    assert!(assignment[1]["halted"].is_null());
    // A released lease and a partition with no lease row are both unheld.
    for unheld in [&assignment[2], &assignment[3]] {
        assert!(unheld["instance"].is_null(), "{unheld}");
        assert!(unheld["epoch"].is_null(), "{unheld}");
        assert!(unheld["hostname"].is_null(), "{unheld}");
    }
    assert_eq!(assignment[3]["partition"], 3);
}

#[tokio::test]
async fn single_mode_status_fields_are_null() {
    let app = single();
    let (_, source) = get(&app, "/api/v1/sources/main").await;
    assert!(
        source["leader"].is_null() && source["standbys"].is_null(),
        "{source}"
    );
    let (_, pipeline) = get(&app, "/api/v1/pipelines/orders").await;
    assert!(pipeline["assignment"].is_null(), "{pipeline}");
}

#[tokio::test]
async fn expired_lease_naming_a_holder_is_unheld() {
    let app = expired().await;
    let (_, cluster) = get(&app, "/api/v1/cluster").await;
    for lease in cluster["leases"].as_array().unwrap() {
        assert!(lease["expires_in_ms"].as_i64().unwrap() <= 0, "{lease}");
    }
    let (_, source) = get(&app, "/api/v1/sources/main").await;
    assert!(source["leader"].is_null(), "{source}");
    let (_, orders) = get(&app, "/api/v1/pipelines/orders").await;
    let held = &orders["assignment"][0];
    assert!(
        held["instance"].is_null() && held["epoch"].is_null(),
        "{held}"
    );
}
