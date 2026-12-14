//! `POST /api/v1/pipelines/{pipeline}/pause` and `…/resume` (D19) over memory stores.

mod common;

use std::collections::BTreeMap;

use axum::http::StatusCode;
use common::{OPERATOR, VIEWER, app};
use walle_core::audit::AuditResult;
use walle_core::control::ControlStore as _;
use walle_core::health::ComponentStatus;
use walle_core::instances::InstanceRegistry as _;
use walle_core::log::{LogStore as _, WriterLease};
use walle_testkit::instances_conformance::instance;

const WARNING: &str = "while paused the backlog grows by the source's change rate; at 10 GiB \
                       (backlog.max_bytes) its source stops reading and the WAL is retained on \
                       it (discard: block)";

/// An instance whose only component is a ready `worker:orders`, reporting `paused` for it.
fn worker(id: u128, paused: bool) -> walle_core::instances::Instance {
    let mut i = instance(id);
    i.report.readiness.components = vec![ComponentStatus {
        name: "worker:orders".into(),
        ready: true,
        role_state: None,
        degraded: Vec::new(),
    }];
    i.report.paused = BTreeMap::from([("orders".into(), paused)]);
    i
}

#[tokio::test]
async fn operator_pauses_and_resume_audited() {
    let app = app().await;
    let paused = app
        .post(
            OPERATOR,
            "/api/v1/pipelines/orders/pause",
            r#"{"reason":"sink maintenance"}"#,
        )
        .await;
    assert_eq!(paused.status, StatusCode::OK, "{}", paused.body);
    let body = &paused.body;
    assert_eq!(body["requested"], true, "{body}");
    assert_eq!(body["reason"], "sink maintenance");
    assert!(body["changed_at"].is_string(), "{body}");
    assert_eq!(body["observed"], serde_json::json!([]));
    let control = app.controls.get("orders").await.unwrap().unwrap();
    assert!(control.paused);
    assert_eq!(body["changed_by"], control.changed_by.as_str());

    // A repeated pause answers 200 and is audited too.
    let again = app
        .post(OPERATOR, "/api/v1/pipelines/orders/pause", "{}")
        .await;
    assert_eq!(again.status, StatusCode::OK, "{}", again.body);
    assert_eq!(again.body["requested"], true);
    assert_eq!(again.body["reason"], serde_json::Value::Null);

    let resumed = app
        .post(OPERATOR, "/api/v1/pipelines/orders/resume", "{}")
        .await;
    assert_eq!(resumed.status, StatusCode::OK, "{}", resumed.body);
    assert_eq!(resumed.body["requested"], false);
    assert_eq!(resumed.body["warnings"], serde_json::json!([]));
    assert!(!app.controls.get("orders").await.unwrap().unwrap().paused);
    // Only the pipeline asked for.
    assert_eq!(app.controls.get("audit").await.unwrap(), None);

    let rows = app.audit_rows().await;
    let summary: Vec<(&str, &str, AuditResult, Option<u16>)> = rows
        .iter()
        .map(|r| (r.action.as_str(), r.resource.as_str(), r.result, r.status))
        .collect();
    assert_eq!(
        summary,
        [
            (
                "resume_pipeline",
                "pipeline:orders",
                AuditResult::Ok,
                Some(200)
            ),
            (
                "pause_pipeline",
                "pipeline:orders",
                AuditResult::Ok,
                Some(200)
            ),
            (
                "pause_pipeline",
                "pipeline:orders",
                AuditResult::Ok,
                Some(200)
            ),
        ]
    );
    assert_eq!(rows[0].params, serde_json::json!({}));
    assert_eq!(rows[1].params, serde_json::json!({ "reason": null }));
    assert_eq!(
        rows[2].params,
        serde_json::json!({ "reason": "sink maintenance" })
    );
    assert_eq!(rows[2].actor, control.changed_by);
}

#[tokio::test]
async fn viewer_pause_403() {
    let app = app().await;
    for path in [
        "/api/v1/pipelines/orders/pause",
        "/api/v1/pipelines/orders/resume",
    ] {
        let reply = app.post(VIEWER, path, "{}").await;
        assert_eq!(
            reply.status,
            StatusCode::FORBIDDEN,
            "{path}: {}",
            reply.body
        );
    }
    assert_eq!(app.controls.get("orders").await.unwrap(), None, "unchanged");
    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter().all(|r| r.result == AuditResult::Denied),
        "{rows:?}"
    );
}

#[tokio::test]
async fn pause_unknown_pipeline_404() {
    let app = app().await;
    for path in [
        "/api/v1/pipelines/nope/pause",
        "/api/v1/pipelines/nope/resume",
    ] {
        let reply = app.post(OPERATOR, path, "{}").await;
        assert_eq!(
            reply.status,
            StatusCode::NOT_FOUND,
            "{path}: {}",
            reply.body
        );
        assert_eq!(reply.body["kind"], "pipeline", "{}", reply.body);
        assert_eq!(reply.body["id"], "nope");
    }
    assert!(
        app.controls.all().await.unwrap().is_empty(),
        "nothing written"
    );
}

#[tokio::test]
async fn status_shows_requested_and_observed() {
    let app = app().await;
    app.instances.heartbeat(&worker(1, false)).await.unwrap();
    app.instances.heartbeat(&worker(2, false)).await.unwrap();
    let status = app.get(VIEWER, "/api/v1/pipelines/orders").await;
    assert_eq!(status.body["state"], "running", "{}", status.body);
    assert_eq!(status.body["paused"]["requested"], false);

    let paused = app
        .post(OPERATOR, "/api/v1/pipelines/orders/pause", "{}")
        .await;
    assert_eq!(paused.status, StatusCode::OK, "{}", paused.body);
    let observed = |body: &serde_json::Value| -> Vec<(String, bool)> {
        body["observed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| {
                (
                    o["hostname"].as_str().unwrap().to_owned(),
                    o["paused"].as_bool().unwrap(),
                )
            })
            .collect()
    };
    assert_eq!(
        observed(&paused.body),
        [("host-1".into(), false), ("host-2".into(), false)],
        "no worker has applied it yet"
    );
    let status = app.get(VIEWER, "/api/v1/pipelines/orders").await;
    assert_eq!(status.body["paused"]["requested"], true);
    assert_eq!(
        status.body["state"], "running",
        "not every worker observed it"
    );

    app.instances.heartbeat(&worker(1, true)).await.unwrap();
    let status = app.get(VIEWER, "/api/v1/pipelines/orders").await;
    assert_eq!(status.body["state"], "running", "one of two");
    app.instances.heartbeat(&worker(2, true)).await.unwrap();
    let status = app.get(VIEWER, "/api/v1/pipelines/orders").await;
    assert_eq!(status.body["state"], "paused", "{}", status.body);
    assert_eq!(
        observed(&status.body["paused"]),
        [("host-1".into(), true), ("host-2".into(), true)]
    );
    let listed = app.get(VIEWER, "/api/v1/pipelines").await;
    let orders = listed
        .body
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "orders");
    assert_eq!(orders.unwrap()["state"], "paused");

    app.post(OPERATOR, "/api/v1/pipelines/orders/resume", "{}")
        .await;
    let status = app.get(VIEWER, "/api/v1/pipelines/orders").await;
    assert_eq!(status.body["paused"]["requested"], false);
    assert_eq!(status.body["state"], "running");
}

#[tokio::test]
async fn reason_over_512_is_400() {
    let app = app().await;
    let longest = "é".repeat(512);
    let ok = app
        .post(
            OPERATOR,
            "/api/v1/pipelines/orders/pause",
            &serde_json::json!({ "reason": longest }).to_string(),
        )
        .await;
    assert_eq!(ok.status, StatusCode::OK, "512 characters: {}", ok.body);
    app.post(OPERATOR, "/api/v1/pipelines/orders/resume", "{}")
        .await;

    let over = app
        .post(
            OPERATOR,
            "/api/v1/pipelines/orders/pause",
            &serde_json::json!({ "reason": "x".repeat(513) }).to_string(),
        )
        .await;
    assert_eq!(over.status, StatusCode::BAD_REQUEST, "{}", over.body);
    assert!(!app.controls.get("orders").await.unwrap().unwrap().paused);
    let row = &app.audit_rows().await[0];
    assert_eq!((row.result, row.status), (AuditResult::Error, Some(400)));
}

#[tokio::test]
async fn pause_response_reports_backlog_and_growth_warning() {
    let app = app().await;
    let lease = WriterLease {
        writer: "reader:main".into(),
        epoch: 1,
    };
    let batch = (0..7)
        .map(|n| walle_testkit::change("main", n + 1, 1))
        .collect();
    app.log.append(&lease, 0, batch).await.unwrap();

    let paused = app
        .post(OPERATOR, "/api/v1/pipelines/orders/pause", "{}")
        .await;
    assert_eq!(paused.status, StatusCode::OK, "{}", paused.body);
    let body = &paused.body;
    assert_eq!(body["backlog"]["changes"], 7, "the log lag: {body}");
    // No heartbeat samples yet: the source's rate is unknown.
    assert_eq!(body["backlog"]["ingest_per_sec"], serde_json::Value::Null);
    assert_eq!(body["warnings"], serde_json::json!([WARNING]));

    let status = app.get(VIEWER, "/api/v1/pipelines/orders").await;
    assert_eq!(
        status.body["paused"]["warnings"],
        serde_json::json!([WARNING])
    );
    assert_eq!(status.body["paused"]["backlog"]["changes"], 7);
    assert_eq!(status.body["lag"]["changes"], 7);
}
