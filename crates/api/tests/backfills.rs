//! `/api/v1/backfills` through the shipped router, on memory stores, with a token per role.

mod common;

use axum::http::StatusCode;
use common::{DATA_VIEWER, OPERATOR, VIEWER, app, app_failing_create, one_range};
use walle_core::audit::AuditResult;
use walle_core::backfill::BackfillStore as _;

const START: &str = "/api/v1/backfills";

#[tokio::test]
async fn start_creates_one_per_table_201() {
    let app = app().await;
    let reply = app
        .post(
            OPERATOR,
            START,
            r#"{"source":"main","tables":["public.orders","sales.items"],"filter":"id > 5","pipelines":["audit"]}"#,
        )
        .await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    let items = reply.body.as_array().unwrap();
    assert_eq!(items.len(), 2, "{}", reply.body);
    assert_eq!(items[0]["id"], "bf-1");
    assert_eq!(items[1]["table"], "items");
    assert_eq!(items[1]["namespace"], "sales");
    assert_eq!(items[1]["state"], "pending");
    // The filter can hold row values: without data:read it is left out.
    assert!(items[1].get("filter").is_none(), "{}", reply.body);
    assert_eq!(
        reply.headers["x-walle-redacted"],
        "filter,gave_up.recent_keys,ranges.lo,ranges.hi"
    );
    assert_eq!(items[1]["pipelines"], serde_json::json!(["audit"]));
    assert!(items[1].get("cursor").is_none(), "{}", reply.body);
    assert!(items[1]["created_at"].as_str().unwrap().ends_with('Z'));
    assert!(items[1]["finished_at"].is_null());

    let stored = app.backfills.list(None, &[]).await.unwrap();
    assert_eq!(stored.len(), 2);

    // The audit row records 201, the source, and the request's ids and filter text.
    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.action, "start_backfill");
    assert_eq!(row.resource, "source:main");
    assert_eq!(row.result, AuditResult::Ok);
    assert_eq!(row.status, Some(201));
    assert_eq!(
        row.params,
        serde_json::json!({
            "source": "main",
            "tables": ["public.orders", "sales.items"],
            "filter": "id > 5",
            "pipelines": ["audit"],
        })
    );
}

#[tokio::test]
async fn start_without_pipelines_targets_every_pipeline() {
    let app = app().await;
    let reply = app
        .post(
            OPERATOR,
            START,
            r#"{"source":"main","tables":["public.t"]}"#,
        )
        .await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    assert!(reply.body[0]["pipelines"].is_null());
    assert!(reply.body[0]["filter"].is_null());
}

#[tokio::test]
async fn start_rejects_unqualified_table_400() {
    let app = app().await;
    for tables in [
        r#"["orders"]"#,
        r#"["public.ok","a.b.c"]"#,
        r#"["public.a","public.a"]"#,
        "[]",
    ] {
        let body = format!(r#"{{"source":"main","tables":{tables}}}"#);
        let reply = app.post(OPERATOR, START, &body).await;
        assert_eq!(
            reply.status,
            StatusCode::BAD_REQUEST,
            "{tables}: {}",
            reply.body
        );
    }
    let reply = app
        .post(OPERATOR, START, r#"{"source":"main","tables":["orders"]}"#)
        .await;
    assert!(
        reply.body["detail"]
            .as_str()
            .unwrap()
            .contains("expected schema.table"),
        "{}",
        reply.body
    );
    assert!(app.backfills.list(None, &[]).await.unwrap().is_empty());
    // Each refusal is audited as an error.
    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), 5);
    assert!(
        rows.iter()
            .all(|r| r.result == AuditResult::Error && r.status == Some(400))
    );
}

#[tokio::test]
async fn start_rejects_pipeline_of_other_source_400() {
    let app = app().await;
    for pipeline in ["elsewhere", "ghost"] {
        let body = format!(
            r#"{{"source":"main","tables":["public.t"],"pipelines":["orders","{pipeline}"]}}"#
        );
        let reply = app.post(OPERATOR, START, &body).await;
        assert_eq!(
            reply.status,
            StatusCode::BAD_REQUEST,
            "{pipeline}: {}",
            reply.body
        );
    }
    assert!(app.backfills.list(None, &[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn start_unknown_source_404() {
    let app = app().await;
    let reply = app
        .post(
            OPERATOR,
            START,
            r#"{"source":"nope","tables":["public.t"]}"#,
        )
        .await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
    assert!(app.backfills.list(None, &[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn viewer_cannot_start_403() {
    let app = app().await;
    // Authorization comes before the body is looked at, so even an invalid body is a 403.
    for body in [
        r#"{"source":"main","tables":["public.t"]}"#,
        r#"{"source":"nope","tables":["orders"]}"#,
        r#"{"source":"main","tables":[]}"#,
    ] {
        let reply = app.post(VIEWER, START, body).await;
        assert_eq!(
            reply.status,
            StatusCode::FORBIDDEN,
            "{body}: {}",
            reply.body
        );
    }
    assert!(app.backfills.list(None, &[]).await.unwrap().is_empty());
    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), 3);
    assert!(
        rows.iter()
            .all(|r| r.result == AuditResult::Denied && r.status == Some(403))
    );
    let reply = app
        .post(VIEWER, "/api/v1/backfills/bf-1/cancel", "{}")
        .await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn cancel_running_ok_and_audited() {
    let app = app().await;
    app.post(
        OPERATOR,
        START,
        r#"{"source":"main","tables":["public.a"]}"#,
    )
    .await;
    app.backfills
        .start("bf-1", Some(10), one_range(), None)
        .await
        .unwrap();
    let reply = app
        .post(OPERATOR, "/api/v1/backfills/bf-1/cancel", "{}")
        .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["state"], "cancelled");
    assert!(reply.body["finished_at"].is_string());
    let rows = app.audit_rows().await;
    let row = &rows[0];
    assert_eq!(row.action, "cancel_backfill");
    assert_eq!(row.resource, "backfill:bf-1");
    assert_eq!(row.result, AuditResult::Ok);
    assert_eq!(row.status, Some(200));
    assert_eq!(row.params, serde_json::json!({ "id": "bf-1" }));
}

#[tokio::test]
async fn cancel_completed_409() {
    let app = app().await;
    app.post(
        OPERATOR,
        START,
        r#"{"source":"main","tables":["public.a","public.b"]}"#,
    )
    .await;
    app.backfills.cancel("bf-1").await.unwrap();
    app.backfills.fail("bf-2", "boom", None).await.unwrap();
    for id in ["bf-1", "bf-2"] {
        let reply = app
            .post(OPERATOR, &format!("/api/v1/backfills/{id}/cancel"), "{}")
            .await;
        assert_eq!(reply.status, StatusCode::CONFLICT, "{id}: {}", reply.body);
        assert!(
            reply.body["detail"]
                .as_str()
                .unwrap()
                .contains(&format!("backfill {id} cannot go")),
            "{}",
            reply.body
        );
    }
    let reply = app
        .post(OPERATOR, "/api/v1/backfills/bf-9/cancel", "{}")
        .await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
    assert_eq!(reply.body["kind"], "backfill");
    assert_eq!(reply.body["id"], "bf-9");
}

#[tokio::test]
async fn list_filters_source_and_state() {
    let app = app().await;
    app.post(
        OPERATOR,
        START,
        r#"{"source":"main","tables":["public.a","public.b"]}"#,
    )
    .await;
    app.post(
        OPERATOR,
        START,
        r#"{"source":"other","tables":["public.c"]}"#,
    )
    .await;
    app.backfills.cancel("bf-2").await.unwrap();
    app.backfills
        .start("bf-3", None, one_range(), None)
        .await
        .unwrap();

    let ids = |reply: &common::Reply| -> Vec<String> {
        reply
            .body
            .as_array()
            .unwrap_or_else(|| panic!("{}", reply.body))
            .iter()
            .map(|b| b["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let all = app.get(VIEWER, START).await;
    assert_eq!(ids(&all), ["bf-1", "bf-2", "bf-3"]);
    let main = app.get(VIEWER, "/api/v1/backfills?source=main").await;
    assert_eq!(ids(&main), ["bf-1", "bf-2"]);
    let some = app
        .get(VIEWER, "/api/v1/backfills?state=pending&state=running")
        .await;
    assert_eq!(ids(&some), ["bf-1", "bf-3"]);
    let both = app
        .get(VIEWER, "/api/v1/backfills?source=main&state=cancelled")
        .await;
    assert_eq!(ids(&both), ["bf-2"]);
    let none = app.get(VIEWER, "/api/v1/backfills?state=failed").await;
    assert_eq!(ids(&none), Vec::<String>::new());

    for bad in ["?state=done", "?sources=main", "?source=nope"] {
        let reply = app.get(VIEWER, &format!("{START}{bad}")).await;
        let expected = match bad {
            "?source=nope" => StatusCode::NOT_FOUND,
            _ => StatusCode::BAD_REQUEST,
        };
        assert_eq!(reply.status, expected, "{bad}: {}", reply.body);
    }

    let one = app.get(VIEWER, "/api/v1/backfills/bf-3").await;
    assert_eq!(one.status, StatusCode::OK);
    assert_eq!(one.body["state"], "running");
    assert_eq!(one.body["source"], "other");
    let missing = app.get(VIEWER, "/api/v1/backfills/bf-9").await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    // Reading is not audited.
    assert_eq!(app.audit_rows().await.len(), 2);
}

#[tokio::test]
async fn store_failure_part_way_names_the_created_ids_in_503_and_audit() {
    let app = app_failing_create(2).await;
    let reply = app
        .post(
            OPERATOR,
            START,
            r#"{"source":"main","tables":["public.a","public.b","public.c"]}"#,
        )
        .await;
    assert_eq!(
        reply.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        reply.body
    );
    let detail = reply.body["detail"].as_str().unwrap();
    assert!(detail.contains("bf-1"), "{detail}");
    assert!(!detail.contains("db.internal"), "{detail}");
    assert_eq!(app.backfills.list(None, &[]).await.unwrap().len(), 1);
    let rows = app.audit_rows().await;
    assert_eq!(rows[0].result, AuditResult::Error);
    assert_eq!(rows[0].status, Some(503));
    let audit_detail = rows[0].detail.as_deref().unwrap();
    assert!(audit_detail.contains("bf-1"), "{audit_detail}");
    // The ids are not in the params.
    assert!(!rows[0].params.to_string().contains("bf-1"));
}

/// A backfill's SQL filter can hold row values: it is shown only with `data:read`, and the
/// `x-walle-redacted` header names it otherwise. The audit log keeps it.
#[tokio::test]
async fn filter_shown_only_with_data_read() {
    let app = app().await;
    let started = app
        .post(
            OPERATOR,
            START,
            r#"{"source":"main","tables":["public.orders"],"filter":"email = 'ada@example.com'"}"#,
        )
        .await;
    assert_eq!(started.status, StatusCode::CREATED, "{}", started.body);
    assert!(!started.body.to_string().contains("ada@example.com"));

    for path in [START, "/api/v1/backfills/bf-1"] {
        let redacted = app.get(VIEWER, path).await;
        assert_eq!(redacted.status, StatusCode::OK, "{}", redacted.body);
        assert!(
            !redacted.body.to_string().contains("ada@example.com"),
            "{path}: {}",
            redacted.body
        );
        assert_eq!(
            redacted.headers["x-walle-redacted"], "filter,gave_up.recent_keys,ranges.lo,ranges.hi",
            "{path}"
        );

        let shown = app.get(DATA_VIEWER, path).await;
        assert_eq!(shown.status, StatusCode::OK, "{}", shown.body);
        let view = if shown.body.is_array() {
            &shown.body[0]
        } else {
            &shown.body
        };
        assert_eq!(view["filter"], "email = 'ada@example.com'", "{path}");
        assert!(shown.headers.get("x-walle-redacted").is_none(), "{path}");
    }

    // Without a filter, a data reader sees `null`; others see no field.
    app.post(
        OPERATOR,
        START,
        r#"{"source":"main","tables":["public.items"]}"#,
    )
    .await;
    let shown = app.get(DATA_VIEWER, "/api/v1/backfills/bf-2").await;
    assert_eq!(shown.body["filter"], serde_json::Value::Null);
    assert!(shown.body.as_object().unwrap().contains_key("filter"));

    let cancelled = app
        .post(OPERATOR, "/api/v1/backfills/bf-1/cancel", "{}")
        .await;
    assert_eq!(cancelled.status, StatusCode::OK, "{}", cancelled.body);
    assert!(cancelled.body.get("filter").is_none(), "{}", cancelled.body);
    assert_eq!(
        cancelled.headers["x-walle-redacted"],
        "filter,gave_up.recent_keys,ranges.lo,ranges.hi"
    );

    let row = app
        .audit_rows()
        .await
        .into_iter()
        .rfind(|r| r.action == "start_backfill")
        .unwrap();
    assert_eq!(row.params["tables"], serde_json::json!(["public.orders"]));
    assert_eq!(row.params["filter"], "email = 'ada@example.com'");
}

#[tokio::test]
async fn start_with_key_round_trips() {
    let app = app().await;
    let reply = app
        .post(
            OPERATOR,
            START,
            r#"{"source":"main","tables":["public.events"],"key":["tenant","seq"]}"#,
        )
        .await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    let created = &reply.body[0];
    assert_eq!(created["key"], serde_json::json!(["tenant", "seq"]));
    // Resolved by the reader once it starts.
    assert!(created["key_source"].is_null(), "{}", reply.body);
    assert!(created["key_columns"].is_null(), "{}", reply.body);
    let id = created["id"].as_str().unwrap().to_owned();
    let stored = app.backfills.get(&id).await.unwrap().unwrap();
    assert_eq!(stored.key, Some(vec!["tenant".into(), "seq".into()]));

    let mut plan = one_range();
    plan.key_source = walle_core::backfill::KeySource::Declared;
    plan.key_columns = vec!["tenant".into(), "seq".into()];
    app.backfills.start(&id, None, plan, None).await.unwrap();
    let reply = app.get(OPERATOR, &format!("{START}/{id}")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["key_source"], "declared");
    assert_eq!(
        reply.body["key_columns"],
        serde_json::json!(["tenant", "seq"])
    );

    // Audited with the key.
    let rows = app.audit_rows().await;
    assert_eq!(rows[0].params["key"], serde_json::json!(["tenant", "seq"]));

    // Without a key: null, resolved from the table.
    let reply = app
        .post(
            OPERATOR,
            START,
            r#"{"source":"main","tables":["public.t"]}"#,
        )
        .await;
    assert!(reply.body[0]["key"].is_null(), "{}", reply.body);
}

#[tokio::test]
async fn start_rejects_a_bad_key_400() {
    let app = app().await;
    for key in ["[]", r#"["a",""]"#, r#"["a","a"]"#] {
        let body = format!(r#"{{"source":"main","tables":["public.t"],"key":{key}}}"#);
        let reply = app.post(OPERATOR, START, &body).await;
        assert_eq!(
            reply.status,
            StatusCode::BAD_REQUEST,
            "{key}: {}",
            reply.body
        );
        assert!(
            reply.body["detail"].as_str().unwrap().contains("key"),
            "{key}: {}",
            reply.body
        );
    }
    assert!(app.backfills.list(None, &[]).await.unwrap().is_empty());
}

/// The count of given-up follow-up keys is always shown; the keys are row data, so they need
/// `data:read`, like the filter.
#[tokio::test]
async fn view_shows_gave_up_and_hides_keys_without_data_read() {
    use walle_core::backfill::ChunkDone;

    let app = app().await;
    app.post(
        OPERATOR,
        START,
        r#"{"source":"main","tables":["public.orders"]}"#,
    )
    .await;
    // Nothing given up yet.
    let fresh = app.get(DATA_VIEWER, "/api/v1/backfills/bf-1").await;
    assert_eq!(
        fresh.body["gave_up"],
        serde_json::json!({"count": 0, "recent_keys": []})
    );

    app.backfills
        .start("bf-1", Some(10), one_range(), None)
        .await
        .unwrap();
    app.backfills
        .chunk_done(
            "bf-1",
            0,
            ChunkDone {
                cursor: None,
                rows: 0,
                evicted: 0,
                last: false,
                requeue: Vec::new(),
                settled: Vec::new(),
                gave_up: 2,
                gave_up_keys: vec![vec![Some("7".into())], vec![Some("ada".into()), None]],
            },
            None,
        )
        .await
        .unwrap();

    for path in [START, "/api/v1/backfills/bf-1"] {
        let shown = app.get(DATA_VIEWER, path).await;
        let view = if shown.body.is_array() {
            &shown.body[0]
        } else {
            &shown.body
        };
        assert_eq!(
            view["gave_up"],
            serde_json::json!({"count": 2, "recent_keys": [["7"], ["ada", null]]}),
            "{path}"
        );

        let redacted = app.get(VIEWER, path).await;
        let view = if redacted.body.is_array() {
            &redacted.body[0]
        } else {
            &redacted.body
        };
        assert_eq!(view["gave_up"], serde_json::json!({"count": 2}), "{path}");
        assert!(!redacted.body.to_string().contains("ada"), "{path}");
        assert_eq!(
            redacted.headers["x-walle-redacted"], "filter,gave_up.recent_keys,ranges.lo,ranges.hi",
            "{path}"
        );
    }
}

/// A backfill read in two ranges shows each range's progress. The bounds are row data, so they
/// need `data:read`; the counts do not.
#[tokio::test]
async fn view_lists_ranges_and_throttle() {
    use walle_core::SourceId;
    use walle_core::backfill::{
        ChunkDone, FollowUp, KeySource, RangeSpec, StartPlan, ThrottleMode, ThrottleView,
    };

    let app = app().await;
    let reply = app
        .post(
            OPERATOR,
            START,
            r#"{"source":"main","tables":["public.orders"],"parallelism":4}"#,
        )
        .await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    assert_eq!(reply.body[0]["parallelism"], 4);
    // Not planned yet: no ranges, nothing pending.
    assert_eq!(reply.body[0]["ranges"], serde_json::json!([]));
    assert_eq!(reply.body[0]["followups"], 0);

    let plan = StartPlan {
        key_source: KeySource::PrimaryKey,
        key_columns: vec!["id".into()],
        ranges: vec![
            RangeSpec {
                no: 0,
                lo: None,
                hi: Some("1000".into()),
            },
            RangeSpec {
                no: 1,
                lo: Some("1000".into()),
                hi: None,
            },
        ],
    };
    app.backfills
        .start("bf-1", Some(2000), plan, None)
        .await
        .unwrap();
    let chunk = |cursor: &str, rows, last, requeue: Vec<FollowUp>| ChunkDone {
        cursor: Some(vec![Some(cursor.into())]),
        rows,
        evicted: 1,
        last,
        requeue,
        settled: Vec::new(),
        gave_up: 0,
        gave_up_keys: Vec::new(),
    };
    let follow = |key: &str| FollowUp {
        key: vec![Some(key.into())],
        attempts: 1,
    };
    app.backfills
        .chunk_done("bf-1", 0, chunk("999", 900, true, vec![follow("17")]), None)
        .await
        .unwrap();
    app.backfills
        .chunk_done(
            "bf-1",
            1,
            chunk("1500", 500, false, vec![follow("1200"), follow("1300")]),
            None,
        )
        .await
        .unwrap();

    let shown = app.get(DATA_VIEWER, "/api/v1/backfills/bf-1").await;
    assert_eq!(shown.status, StatusCode::OK, "{}", shown.body);
    assert!(shown.headers.get("x-walle-redacted").is_none());
    assert_eq!(shown.body["parallelism"], 4);
    assert_eq!(shown.body["followups"], 3);
    assert_eq!(
        shown.body["ranges"],
        serde_json::json!([
            {"no": 0, "lo": null, "hi": "1000", "exhausted": true, "rows": 900, "chunks": 1,
             "evicted": 1, "followups": 1, "gave_up": 0},
            {"no": 1, "lo": "1000", "hi": null, "exhausted": false, "rows": 500, "chunks": 1,
             "evicted": 1, "followups": 2, "gave_up": 0},
        ])
    );

    // Without data:read the bounds are left out and named; the counts stay.
    let redacted = app.get(VIEWER, "/api/v1/backfills/bf-1").await;
    assert_eq!(
        redacted.headers["x-walle-redacted"],
        "filter,gave_up.recent_keys,ranges.lo,ranges.hi"
    );
    let ranges = redacted.body["ranges"].as_array().unwrap();
    assert_eq!(ranges.len(), 2);
    for range in ranges {
        assert!(
            range.get("lo").is_none() && range.get("hi").is_none(),
            "{range}"
        );
    }
    assert_eq!(ranges[1]["followups"], 2);
    assert_eq!(ranges[1]["rows"], 500);
    assert!(
        !redacted.body.to_string().contains("1000"),
        "{}",
        redacted.body
    );
    assert_eq!(redacted.body["followups"], 3);

    // The source shows its throttle once the reader recorded one; null before.
    let before = app.get(VIEWER, "/api/v1/sources/main").await;
    assert_eq!(before.status, StatusCode::OK, "{}", before.body);
    assert!(
        before.body["backfill_throttle"].is_null(),
        "{}",
        before.body
    );
    app.backfills
        .record_throttle(
            &SourceId::from("main"),
            &ThrottleView {
                state: ThrottleMode::Throttled,
                reasons: vec!["slot_lag".into()],
                limit: 2,
                max: 4,
                updated_at: 0,
            },
            None,
        )
        .await
        .unwrap();
    for path in ["/api/v1/sources/main", "/api/v1/sources"] {
        let reply = app.get(VIEWER, path).await;
        let source = if reply.body.is_array() {
            reply
                .body
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["id"] == "main")
                .unwrap()
                .clone()
        } else {
            reply.body.clone()
        };
        let throttle = &source["backfill_throttle"];
        assert_eq!(throttle["state"], "throttled", "{path}: {source}");
        assert_eq!(throttle["reasons"], serde_json::json!(["slot_lag"]));
        assert_eq!(
            (throttle["limit"].as_u64(), throttle["max"].as_u64()),
            (Some(2), Some(4))
        );
        assert!(throttle["updated_at"].as_str().unwrap().ends_with('Z'));
    }
    // Another source has none.
    let other = app.get(VIEWER, "/api/v1/sources/other").await;
    assert!(other.body["backfill_throttle"].is_null(), "{}", other.body);
}

#[tokio::test]
async fn start_with_parallelism_validates_bounds() {
    let app = app().await;
    for bad in [0, 65] {
        let body = format!(r#"{{"source":"main","tables":["public.t"],"parallelism":{bad}}}"#);
        let reply = app.post(OPERATOR, START, &body).await;
        assert_eq!(
            reply.status,
            StatusCode::BAD_REQUEST,
            "{bad}: {}",
            reply.body
        );
        assert!(
            reply.body["detail"]
                .as_str()
                .unwrap()
                .contains("parallelism"),
            "{bad}: {}",
            reply.body
        );
    }
    assert!(app.backfills.list(None, &[]).await.unwrap().is_empty());

    // The bounds themselves are accepted, and recorded for the reader.
    for ok in [1, 64] {
        let body = format!(r#"{{"source":"main","tables":["public.t{ok}"],"parallelism":{ok}}}"#);
        let reply = app.post(OPERATOR, START, &body).await;
        assert_eq!(reply.status, StatusCode::CREATED, "{ok}: {}", reply.body);
        assert_eq!(reply.body[0]["parallelism"], ok);
    }
    let stored = app.backfills.get("bf-2").await.unwrap().unwrap();
    assert_eq!(stored.parallelism, Some(64));

    // Absent: the source's default applies when the reader plans the table.
    let reply = app
        .post(
            OPERATOR,
            START,
            r#"{"source":"main","tables":["public.u"]}"#,
        )
        .await;
    assert!(reply.body[0]["parallelism"].is_null(), "{}", reply.body);

    // The audit row records the request's parallelism.
    let rows = app.audit_rows().await;
    let row = rows.iter().find(|r| r.params["parallelism"] == 64).unwrap();
    assert_eq!(row.action, "start_backfill");
}
