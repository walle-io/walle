//! `/api/v1/pipelines/{pipeline}/replays` and `/api/v1/replays` through the shipped router, on
//! memory stores, with a token per role.

mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::http::StatusCode;
use common::{App, DATA_VIEWER, OPERATOR, Reply, VIEWER, replay_app};
use serde_json::{Value as Json, json};
use walle_core::audit::AuditResult;
use walle_core::control::ControlStore as _;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogNamespaces as _, Offset, WriterLease};
use walle_core::replay::{
    LossReport, ReplayCounters, ReplayFailure, ReplayId, ReplayState, ReplayStore as _, Undelivered,
};
use walle_core::retention::LogRetention as _;
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_core::{Position, SourceId};

const HOUR: Duration = Duration::from_secs(3600);
const START: &str = "/api/v1/pipelines/orders/replays";
const LIST: &str = "/api/v1/replays";
const LONG_AGO: &str = "2000-01-01T00:00:00Z";

fn column(name: &str, type_name: &str, key_ordinal: Option<u16>) -> Column {
    Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable: false,
        key_ordinal,
        source: json!({}),
    }
}

/// `main` has shown `public.orders` (keyed by `id int4`), `public.items` and `public.secret`; its
/// partition 0 holds offsets 0..4 (two batches) and partition 1 offsets 0..2.
async fn seeded_with(keep: Duration) -> App {
    let app = replay_app(keep).await;
    for table in ["orders", "items", "secret"] {
        app.schemas
            .register(NewSchema {
                source_id: SourceId::from("main"),
                namespace: "public".into(),
                table: table.into(),
                columns: vec![column("id", "int4", Some(1)), column("note", "text", None)],
                first_position: Position::postgres(1, 0),
            })
            .await
            .unwrap();
    }
    append(&app, 0, 1..3).await;
    append(&app, 0, 3..5).await;
    append(&app, 1, 5..7).await;
    app
}

async fn seeded() -> App {
    seeded_with(HOUR).await
}

async fn append(app: &App, partition: u32, lsns: std::ops::Range<u64>) {
    let lease = WriterLease {
        writer: "reader:main".into(),
        epoch: 1,
    };
    let batch = lsns.map(|n| walle_testkit::change("main", n, 1)).collect();
    app.views[&"main".into()]
        .append(&lease, partition, batch)
        .await
        .unwrap();
}

/// Partition 0 of `main` loses its first batch: the live group is past it and it is trimmed.
async fn trim_first_batch(app: &App) {
    let group = ConsumerGroup("orders".into());
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    let view = &app.views[&"main".into()];
    view.join(&group, &lease, 0).await.unwrap();
    view.commit(&group, &lease, 0, Offset(2)).await.unwrap();
    let namespaces = app.log.namespaces().await.unwrap();
    let main = namespaces.iter().find(|n| n.id == "main").unwrap();
    app.log
        .trim(main.base, Duration::ZERO, 10, None)
        .await
        .unwrap();
    assert_eq!(view.oldest(0).await.unwrap().start, Offset(2));
}

/// Partition 0 loses its first batch as an older walle version trims it, recording nothing.
async fn trim_first_batch_unrecorded(app: &App) {
    let namespaces = app.log.namespaces().await.unwrap();
    let main = namespaces.iter().find(|n| n.id == "main").unwrap();
    app.log.test_trim_unrecorded(main.base, Offset(2)).await;
}

fn id(reply: &Reply) -> String {
    reply.body["id"].as_str().unwrap().to_owned()
}

async fn start(app: &App, body: Json) -> Reply {
    app.post(OPERATOR, START, &body.to_string()).await
}

/// A started replay of everything.
async fn started(app: &App) -> String {
    let reply = start(app, json!({ "since": LONG_AGO })).await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    id(&reply)
}

fn one(id: &str) -> String {
    format!("{LIST}/{id}")
}

fn cancel_path(id: &str) -> String {
    format!("{LIST}/{id}/cancel")
}

async fn stored(app: &App) -> Vec<walle_core::replay::Replay> {
    app.replays.list(None, &[]).await.unwrap()
}

async fn holds_nothing(app: &App) -> bool {
    !app.log.usage().await.unwrap().has_replay_groups()
}

#[tokio::test]
async fn start_by_time_201_with_status_and_audit() {
    let app = seeded().await;
    let reply = start(&app, json!({ "since": "2000-01-01T02:00:00+02:00" })).await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    let body = &reply.body;
    assert!(id(&reply).starts_with("rp-1-"), "{body}");
    assert_eq!(body["pipeline"], "orders");
    assert_eq!(body["source"], "main");
    assert_eq!(body["target"], Json::Null);
    assert_eq!(body["delivery"], "at_least_once");
    assert_eq!(body["state"], "pending");
    assert_eq!(body["selection"]["kind"], "time");
    assert_eq!(body["selection"]["since"], "2000-01-01T00:00:00.000000Z");
    assert!(body["selection"]["until"].as_str().unwrap().ends_with('Z'));
    assert_eq!(
        body["ranges"],
        json!([
            { "partition": 0, "from": 0, "to": 4, "cursor": 0 },
            { "partition": 1, "from": 0, "to": 2, "cursor": 0 },
        ])
    );
    assert_eq!(body["entries_left"], 6);
    for counter in ["delivered", "filtered", "skipped", "epoch", "key_count"] {
        assert_eq!(body[counter], 0, "{counter}: {body}");
    }
    assert_eq!(body["error"], Json::Null);
    assert_eq!(body["warning"], Json::Null);
    assert_eq!(body["created_by"], "token:operator");
    assert!(body["created_at"].as_str().unwrap().ends_with('Z'));
    assert_eq!(body["finished_at"], Json::Null);
    assert!(
        body["held_entries"].is_u64() && body["held_bytes"].is_u64(),
        "{body}"
    );
    assert_eq!(app.wakes.load(Ordering::SeqCst), 1);

    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.action, "replay.start");
    assert_eq!(row.resource, "pipeline:orders");
    assert_eq!(row.result, AuditResult::Ok);
    assert_eq!(row.status, Some(201));
    assert_eq!(
        row.params,
        json!({ "pipeline": "orders", "since": "2000-01-01T02:00:00+02:00" })
    );
}

#[tokio::test]
async fn start_by_offsets_to_a_target() {
    let app = seeded().await;
    let body = json!({
        "ranges": [{ "partition": 0, "from": 1, "to": 3 }, { "partition": 1, "from": 0 }],
        "tables": ["public.orders", "public.items"],
        "target": "warehouse",
        "rate": 5,
    });
    let reply = start(&app, body.clone()).await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    assert_eq!(reply.body["target"], "warehouse");
    assert_eq!(reply.body["delivery"], "exactly_once");
    assert_eq!(reply.body["selection"], json!({ "kind": "offsets" }));
    assert_eq!(reply.body["rate"], 5);
    assert_eq!(reply.body["tables"], body["tables"]);
    assert_eq!(reply.body["entries_left"], 4);
    let mut params = body;
    params["pipeline"] = "orders".into();
    assert_eq!(app.audit_rows().await[0].params, params);
}

#[tokio::test]
async fn keys_are_stored_canonical_and_never_audited() {
    let app = seeded().await;
    let body = json!({
        "since": LONG_AGO,
        "tables": ["public.orders"],
        "keys": [{ "id": "424242" }, { "id": 5.0 }],
    });
    let reply = start(&app, body).await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    let replay = &stored(&app).await[0];
    let keys = serde_json::to_value(replay.keys.as_ref().unwrap()).unwrap();
    assert_eq!(keys, json!([{ "id": 424242 }, { "id": 5 }]));

    // The operator has no data:read.
    assert!(reply.body.get("keys").is_none(), "{}", reply.body);
    assert_eq!(reply.body["key_count"], 2);
    assert_eq!(reply.headers["x-walle-redacted"], "keys");
    for path in [one(&id(&reply)), LIST.to_owned()] {
        let hidden = app.get(VIEWER, &path).await;
        assert!(
            !hidden.body.to_string().contains("424242"),
            "{}",
            hidden.body
        );
        assert_eq!(hidden.headers["x-walle-redacted"], "keys");
        let shown = app.get(DATA_VIEWER, &path).await;
        assert!(shown.body.to_string().contains("424242"), "{}", shown.body);
        assert!(!shown.headers.contains_key("x-walle-redacted"));
    }

    let row = &app.audit_rows().await[0];
    assert_eq!(
        row.params,
        json!({
            "pipeline": "orders",
            "since": LONG_AGO,
            "tables": ["public.orders"],
            "keys": { "count": 2, "table": "public.orders" },
        })
    );
}

#[tokio::test]
async fn a_dry_run_answers_the_ranges_and_leaves_nothing() {
    let app = seeded().await;
    let reply = start(
        &app,
        json!({ "since": LONG_AGO, "tables": ["public.items"], "dry_run": true }),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(
        reply.body,
        json!({
            "ranges": [
                { "partition": 0, "from": 0, "to": 4 },
                { "partition": 1, "from": 0, "to": 2 },
            ],
            "max_entries": 6,
            "routed_by": [],
        })
    );
    assert!(stored(&app).await.is_empty());
    assert!(holds_nothing(&app).await);
    assert_eq!(app.wakes.load(Ordering::SeqCst), 0);
    let row = &app.audit_rows().await[0];
    assert_eq!(row.action, "replay.start");
    assert_eq!(row.status, Some(200));
    assert_eq!(row.params["dry_run"], true);
}

/// Where the pipeline's route names the topic, a target's own does not count: the preview says so,
/// and only for that target.
#[tokio::test]
async fn a_dry_run_says_when_the_route_decides_where_changes_go() {
    let app = seeded().await;
    let dry = async |target: Option<&str>| {
        let body = json!({ "since": LONG_AGO, "target": target, "dry_run": true });
        start(&app, body).await.body["routed_by"].clone()
    };
    assert_eq!(dry(Some("routed")).await, json!(["topic"]));
    assert_eq!(dry(Some("warehouse")).await, json!([]));
    assert_eq!(dry(None).await, json!([]));
}

#[tokio::test]
async fn unknown_pipeline_and_target_404() {
    let app = seeded().await;
    let body = json!({ "since": LONG_AGO }).to_string();
    let reply = app
        .post(OPERATOR, "/api/v1/pipelines/ghost/replays", &body)
        .await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
    assert_eq!(reply.body["kind"], "pipeline");
    assert_eq!(reply.body["id"], "ghost");
    for dry_run in [false, true] {
        let reply = start(
            &app,
            json!({ "since": LONG_AGO, "target": "lake", "dry_run": dry_run }),
        )
        .await;
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
        assert_eq!(reply.body["kind"], "replay target");
        assert_eq!(reply.body["id"], "lake");
    }
    assert!(stored(&app).await.is_empty());
}

#[tokio::test]
async fn a_bad_request_is_400_invalid_replay() {
    let many = |n: usize, item: Json| vec![item; n];
    let cases: Vec<(Json, &str)> = vec![
        (json!({}), "give a time range or offset ranges"),
        (
            json!({ "since": LONG_AGO, "ranges": [{ "partition": 0, "from": 0 }] }),
            "not both",
        ),
        (json!({ "until": LONG_AGO }), "until needs since"),
        (
            json!({ "since": LONG_AGO, "until": LONG_AGO }),
            "until must be after since",
        ),
        (
            json!({ "since": "yesterday" }),
            "since: not an RFC 3339 time",
        ),
        (
            json!({ "since": "2000-01-01T00:00:00" }),
            "since: not an RFC 3339 time",
        ),
        (
            json!({ "since": LONG_AGO, "until": "2001-01-01" }),
            "until: not an RFC 3339 time",
        ),
        (json!({ "since": LONG_AGO, "rate": 0 }), "rate"),
        (
            json!({ "since": LONG_AGO, "rate": 2_147_483_648_u32 }),
            "rate must be at most 2147483647",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["orders"] }),
            "schema.table",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["public.items", "public.items"] }),
            "more than once",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["public.nope"] }),
            "has shown no change of public.nope",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["public.secret"] }),
            "does not select public.secret",
        ),
        (
            json!({ "since": LONG_AGO, "keys": [{ "id": 987654 }] }),
            "bad replay keys",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["public.orders", "public.items"],
                    "keys": [{ "id": 987654 }] }),
            "bad replay keys",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["public.orders"],
                    "keys": [{ "note": "987654" }] }),
            "bad replay keys",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["public.orders"],
                    "keys": [{ "id": "a987654" }] }),
            "bad replay keys",
        ),
        (
            json!({ "since": LONG_AGO, "tables": many(101, json!("public.items")) }),
            "at most 100 tables",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["public.orders"],
                    "keys": many(1001, json!({ "id": 1 })) }),
            "at most 1000 keys",
        ),
        (
            json!({ "ranges": many(1025, json!({ "partition": 0, "from": 0 })) }),
            "at most 1024 ranges",
        ),
        (
            json!({ "ranges": [{ "partition": 0, "from": 3, "to": 2 }] }),
            "bad range for partition 0",
        ),
        (
            json!({ "ranges": [{ "partition": 0, "from": 0, "to": 99 }] }),
            "bad range for partition 0",
        ),
        (
            json!({ "ranges": [{ "partition": 7, "from": 0 }] }),
            "partition 7 out of range",
        ),
    ];
    for (body, expected) in cases {
        // A fresh app each time: the mutation rate limit is per caller.
        let app = &seeded().await;
        let reply = start(app, body.clone()).await;
        let shown = body.to_string().chars().take(120).collect::<String>();
        assert_eq!(
            reply.status,
            StatusCode::BAD_REQUEST,
            "{shown}: {}",
            reply.body
        );
        assert_eq!(reply.body["code"], "invalid_replay", "{shown}");
        let detail = reply.body["detail"].as_str().unwrap();
        assert!(detail.contains(expected), "{shown}: {detail}");
        assert!(!detail.contains("987654"), "{detail}");
        assert!(stored(app).await.is_empty(), "{shown}");
        let rows = app.audit_rows().await;
        assert_eq!(rows[0].result, AuditResult::Error, "{shown}");
        assert!(!format!("{rows:?}").contains("987654"), "{shown}");
    }
}

#[tokio::test]
async fn an_unreadable_body_is_refused() {
    let app = seeded().await;
    let reply = app
        .post(
            OPERATOR,
            START,
            r#"{"since":"2000-01-01T00:00:00Z","nope":1}"#,
        )
        .await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{}", reply.body);
    let huge = format!(r#"{{"target":"{}"}}"#, "x".repeat(70 * 1024));
    let reply = app.post(OPERATOR, START, &huge).await;
    assert_eq!(
        reply.status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "{}",
        reply.body
    );
}

#[tokio::test]
async fn nothing_to_replay_422() {
    let app = seeded().await;
    for dry_run in [false, true] {
        let reply = start(
            &app,
            json!({ "ranges": [{ "partition": 0, "from": 4 }], "dry_run": dry_run }),
        )
        .await;
        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            reply.body
        );
        assert_eq!(reply.body["code"], "replay_empty");
        let detail = reply.body["detail"].as_str().unwrap();
        assert!(detail.contains("nothing in the log matches"), "{detail}");
    }
    assert!(stored(&app).await.is_empty());
}

#[tokio::test]
async fn a_trimmed_offset_range_is_409_naming_each_partition() {
    for (keep, keep_hint) in [(HOUR, false), (Duration::ZERO, true)] {
        let app = seeded_with(keep).await;
        trim_first_batch(&app).await;
        let ranges = json!([{ "partition": 0, "from": 1 }]);
        for dry_run in [false, true] {
            let reply = start(&app, json!({ "ranges": ranges, "dry_run": dry_run })).await;
            assert_eq!(reply.status, StatusCode::CONFLICT, "{}", reply.body);
            assert_eq!(reply.body["code"], "replay_range_trimmed");
            assert_eq!(
                reply.body["partitions"],
                json!([{ "partition": 0, "deleted": true, "from": 1, "start": 2 }])
            );
            let detail = reply.body["detail"].as_str().unwrap();
            assert!(detail.contains("offset 1 was trimmed"), "{detail}");
            assert!(detail.contains("from_log_start"), "{detail}");
            assert!(!detail.contains("--from-log-start"), "{detail}");
            assert_eq!(
                detail.contains("log.retention.keep is 0"),
                keep_hint,
                "{detail}"
            );
        }
        assert!(stored(&app).await.is_empty());
        assert!(holds_nothing(&app).await);
        let reply = start(&app, json!({ "ranges": ranges, "from_log_start": true })).await;
        assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
        assert_eq!(reply.body["ranges"][0]["from"], 2);
    }
}

#[tokio::test]
async fn a_trimmed_time_range_is_409_with_log_starts() {
    for (keep, keep_hint) in [(HOUR, false), (Duration::ZERO, true)] {
        let app = seeded_with(keep).await;
        trim_first_batch(&app).await;
        for dry_run in [false, true] {
            let reply = start(&app, json!({ "since": LONG_AGO, "dry_run": dry_run })).await;
            assert_eq!(reply.status, StatusCode::CONFLICT, "{}", reply.body);
            assert_eq!(reply.body["code"], "replay_range_trimmed");
            let partitions = reply.body["partitions"].as_array().unwrap();
            assert_eq!(partitions.len(), 1, "{}", reply.body);
            assert_eq!(partitions[0]["partition"], 0);
            assert_eq!(partitions[0]["start"], 2);
            assert!(partitions[0].get("from").is_none(), "{}", reply.body);
            assert!(
                partitions[0]["oldest_append_at"]
                    .as_str()
                    .unwrap()
                    .ends_with('Z')
            );
            let detail = reply.body["detail"].as_str().unwrap();
            // The trim recorded what it deleted, so this is certain.
            assert!(detail.contains("were deleted"), "{detail}");
            assert_eq!(partitions[0]["deleted"], true);
            assert!(detail.contains("from_log_start"), "{detail}");
            assert_eq!(
                detail.contains("log.retention.keep is 0"),
                keep_hint,
                "{detail}"
            );
        }
        assert!(holds_nothing(&app).await);
    }
}

/// A trim of an older version left no record of what it deleted.
#[tokio::test]
async fn an_unrecorded_trim_may_have_deleted_entries() {
    let app = seeded_with(HOUR).await;
    trim_first_batch_unrecorded(&app).await;
    let reply = start(&app, json!({ "since": LONG_AGO })).await;
    assert_eq!(reply.status, StatusCode::CONFLICT, "{}", reply.body);
    assert_eq!(reply.body["partitions"][0]["deleted"], false);
    let detail = reply.body["detail"].as_str().unwrap();
    assert!(detail.contains("may already be deleted"), "{detail}");
}

#[tokio::test]
async fn the_list_is_newest_first_and_filtered() {
    let app = seeded().await;
    let first = started(&app).await;
    let second = started(&app).await;
    let third = {
        let body = json!({ "ranges": [{ "partition": 0, "from": 0 }] }).to_string();
        append_other(&app).await;
        let reply = app
            .post(OPERATOR, "/api/v1/pipelines/elsewhere/replays", &body)
            .await;
        assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
        id(&reply)
    };
    app.replays.cancel(&ReplayId(first.clone())).await.unwrap();

    let ids = |reply: &Reply| -> Vec<String> {
        let items = reply.body.as_array().unwrap();
        items
            .iter()
            .map(|r| r["id"].as_str().unwrap().to_owned())
            .collect()
    };
    for (query, expected) in [
        ("", vec![&third, &second, &first]),
        ("?pipeline=orders", vec![&second, &first]),
        ("?state=cancelled", vec![&first]),
        (
            "?state=pending&state=cancelled&pipeline=orders",
            vec![&second, &first],
        ),
        ("?state=failed", vec![]),
    ] {
        let reply = app.get(VIEWER, &format!("{LIST}{query}")).await;
        assert_eq!(reply.status, StatusCode::OK, "{query}: {}", reply.body);
        let expected: Vec<String> = expected.into_iter().cloned().collect();
        assert_eq!(ids(&reply), expected, "{query}");
    }
    for query in ["?state=nope", "?limit=3"] {
        let reply = app.get(VIEWER, &format!("{LIST}{query}")).await;
        assert_eq!(
            reply.status,
            StatusCode::BAD_REQUEST,
            "{query}: {}",
            reply.body
        );
    }
    let reply = app.get(VIEWER, &format!("{LIST}?pipeline=ghost")).await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
}

async fn append_other(app: &App) {
    let lease = WriterLease {
        writer: "reader:other".into(),
        epoch: 1,
    };
    app.views[&"other".into()]
        .append(&lease, 0, vec![walle_testkit::change("other", 1, 1)])
        .await
        .unwrap();
}

#[tokio::test]
async fn an_unknown_replay_is_404() {
    let app = seeded().await;
    for reply in [
        app.get(VIEWER, &one("rp-9-00000000")).await,
        app.post(OPERATOR, &cancel_path("rp-9-00000000"), "{}")
            .await,
    ] {
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
        assert_eq!(reply.body["kind"], "replay");
        assert_eq!(reply.body["id"], "rp-9-00000000");
    }
}

#[tokio::test]
async fn a_running_replay_shows_its_groups_offsets() {
    let app = seeded_with(Duration::ZERO).await;
    // The live group is past everything, so the replay alone holds what it has not delivered.
    let live = ConsumerGroup("orders".into());
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    let view = &app.views[&"main".into()];
    for (partition, end) in [(0, 4), (1, 2)] {
        view.join(&live, &lease, partition).await.unwrap();
        view.commit(&live, &lease, partition, Offset(end))
            .await
            .unwrap();
    }
    let replay = ReplayId(started(&app).await);
    let claimed = app.replays.claim_running(&replay, 3, 2).await.unwrap();
    view.commit_existing(&claimed.group(), &lease, 0, Offset(2))
        .await
        .unwrap();

    let reply = app.get(VIEWER, &one(&replay.0)).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["state"], "running");
    assert_eq!(reply.body["epoch"], 3);
    assert_eq!(reply.body["ranges"][0]["cursor"], 2);
    assert_eq!(reply.body["ranges"][1]["cursor"], 0);
    assert_eq!(reply.body["entries_left"], 4);
    assert_eq!(reply.body["held_entries"], 4);
    assert!(
        reply.body["held_bytes"].as_u64().unwrap() > 0,
        "{}",
        reply.body
    );
    let list = app.get(VIEWER, LIST).await;
    assert_eq!(list.body[0], reply.body);

    let cancelled = app.post(OPERATOR, &cancel_path(&replay.0), "{}").await;
    assert_eq!(
        cancelled.body["ranges"][0]["cursor"], 2,
        "{}",
        cancelled.body
    );
    assert_eq!(cancelled.body["held_entries"], 0);
    assert_eq!(cancelled.body["held_bytes"], 0);
}

#[tokio::test]
async fn a_failed_replay_shows_where_and_why() {
    let app = seeded().await;
    let replay = ReplayId(started(&app).await);
    app.replays
        .fail(
            &replay,
            ReplayFailure::Rejected {
                partition: 1,
                offset: Offset(1),
                reason: "the kafka sink did not take the change; walle's log has its error".into(),
            },
        )
        .await
        .unwrap();
    // Every reason is walle's own text (`crates/worker/src/partition/replay.rs`): it quotes no row,
    // and everyone sees it.
    for who in [VIEWER, DATA_VIEWER] {
        let shown = app.get(who, &one(&replay.0)).await;
        assert_eq!(shown.body["state"], "failed");
        assert_eq!(
            shown.body["error"],
            json!({
                "message": "the kafka sink did not take the change; walle's log has its error",
                "partition": 1,
                "offset": 1,
            })
        );
        assert!(shown.body["finished_at"].is_string());
    }
    let other = ReplayId(started(&app).await);
    app.replays
        .fail(&other, ReplayFailure::Fatal("the pipeline is gone".into()))
        .await
        .unwrap();
    let reply = app.get(VIEWER, &one(&other.0)).await;
    assert_eq!(
        reply.body["error"],
        json!({ "message": "the pipeline is gone" })
    );
}

fn lost(partition: u32, from: u64, to: u64, changes: u64) -> Undelivered {
    Undelivered {
        partition,
        from: Offset(from),
        to: Offset(to),
        changes,
    }
}

/// What an `at_most_once` replay lost is shown with where it is, and warned of, in every state,
/// also when it was found out after the end.
#[tokio::test]
async fn undelivered_changes_are_shown_and_warned_of() {
    let app = seeded().await;
    let fresh = start(&app, json!({ "since": LONG_AGO })).await.body;
    assert_eq!(fresh["undelivered"], 0);
    assert_eq!(fresh["undelivered_ranges"], json!([]));
    let report = LossReport {
        resent: vec![],
        lost: vec![lost(1, 0, 2, 2), lost(0, 1, 3, 1)],
    };
    for end in [
        ReplayState::Running,
        ReplayState::Completed,
        ReplayState::Cancelled,
        ReplayState::Failed,
    ] {
        let replay = ReplayId(started(&app).await);
        app.replays.claim_running(&replay, 1, 9).await.unwrap();
        match end {
            ReplayState::Cancelled => drop(app.replays.cancel(&replay).await.unwrap()),
            ReplayState::Running => {}
            _ => {
                let failure = ReplayFailure::Fatal("x".into());
                let failure = (end == ReplayState::Failed).then_some(failure);
                let done = app.replays.finish(&replay, 1, end, failure).await;
                done.unwrap();
            }
        }
        app.replays
            .record_losses(&replay, 1, &report)
            .await
            .unwrap();
        let body = app.get(VIEWER, &one(&replay.0)).await.body;
        assert_eq!(body["state"], end.as_str());
        assert_eq!(body["undelivered"], 3);
        assert_eq!(
            body["undelivered_ranges"],
            json!([
                { "partition": 0, "from": 1, "to": 3, "changes": 1 },
                { "partition": 1, "from": 0, "to": 2, "changes": 2 },
            ])
        );
        let warning = body["warning"].as_str().unwrap();
        assert!(
            warning.starts_with("3 changes may not have reached the target"),
            "{warning}"
        );
        assert!(warning.contains("next step"), "{warning}");
        if end == ReplayState::Running {
            assert_eq!(body["next_step"], Json::Null);
            continue;
        }
        let next = body["next_step"].as_str().unwrap();
        // Once it was cut short, all that was not seen to arrive, not only what is lost.
        let ranges = match end {
            ReplayState::Completed => "partition 0 offsets 1..3, partition 1 offsets 0..2.",
            _ => "partition 0 offsets 0..4, partition 1 offsets 0..2.",
        };
        // The new replay would fail again, or find the entries gone.
        for told in [
            ranges,
            "Fix the cause first",
            "Start soon",
            "no longer keeps the entries",
        ] {
            assert!(next.contains(told), "{told}: {next}");
        }
    }
}

/// Why a replay does not move is said to every viewer, since it holds no row data.
#[tokio::test]
async fn a_replay_that_waits_says_why() {
    let app = seeded().await;
    let replay = started(&app).await;
    let paused = app.controls.set_paused("orders", true, None, "op").await;
    let at = u64::try_from(paused.unwrap().changed_at).unwrap();
    let at = std::time::UNIX_EPOCH + Duration::from_micros(at);
    for path in [one(&replay), LIST.to_owned()] {
        let body = app.get(VIEWER, &path).await.body;
        let shown = if path == LIST { &body[0] } else { &body };
        assert_eq!(
            shown["waiting"],
            json!({
                "reason": "paused",
                "message": "its pipeline is paused: it goes on when the pipeline is resumed",
                "since": humantime::format_rfc3339_micros(at).to_string(),
                "attempts": null,
            })
        );
    }
    let cancelled = app.post(OPERATOR, &cancel_path(&replay), "{}").await;
    assert_eq!(cancelled.body["waiting"], Json::Null);
}

/// Keys that matched, and whose change was lost, did not match nothing.
#[tokio::test]
async fn a_lost_keyed_change_is_not_blamed_on_the_keys() {
    let app = seeded().await;
    let keyed = json!({
        "since": LONG_AGO, "tables": ["public.orders"], "keys": [{ "id": 1 }],
    });
    let replay = ReplayId(id(&start(&app, keyed).await));
    app.replays.claim_running(&replay, 1, 9).await.unwrap();
    let report = LossReport {
        resent: vec![],
        lost: vec![lost(0, 1, 2, 1)],
    };
    app.replays
        .record_losses(&replay, 1, &report)
        .await
        .unwrap();
    let done = app.replays.finish(&replay, 1, ReplayState::Completed, None);
    done.await.unwrap();
    let body = app.get(VIEWER, &one(&replay.0)).await.body;
    let warning = body["warning"].as_str().unwrap();
    assert!(warning.starts_with("1 change may not"), "{warning}");
    assert!(!warning.contains("keys may not match"), "{warning}");
}

#[tokio::test]
async fn keys_that_delivered_nothing_get_a_warning() {
    let app = seeded().await;
    let keyed = json!({
        "since": LONG_AGO, "tables": ["public.orders"], "keys": [{ "id": 1 }],
    });
    let finish = async |body: Json, delta: ReplayCounters| {
        let reply = start(&app, body).await;
        let replay = ReplayId(id(&reply));
        app.replays.claim_running(&replay, 1, 9).await.unwrap();
        app.replays.progress(&replay, 1, delta, true).await.unwrap();
        app.replays
            .finish(&replay, 1, ReplayState::Completed, None)
            .await
            .unwrap();
        app.get(VIEWER, &one(&replay.0)).await.body["warning"].clone()
    };
    let filtered = ReplayCounters {
        filtered: 6,
        ..Default::default()
    };
    let warning = finish(keyed.clone(), filtered).await;
    let warning = warning.as_str().unwrap();
    assert!(warning.contains("no change was delivered"), "{warning}");
    assert!(warning.contains("keys may not match"), "{warning}");
    for delta in [
        ReplayCounters {
            delivered: 1,
            ..Default::default()
        },
        ReplayCounters {
            skipped: 1,
            ..Default::default()
        },
    ] {
        assert_eq!(finish(keyed.clone(), delta).await, Json::Null);
    }
    let unkeyed = json!({ "since": LONG_AGO });
    assert_eq!(finish(unkeyed, filtered).await, Json::Null);
}

#[tokio::test]
async fn a_replay_with_undecodable_keys_is_shown_and_cancellable() {
    let app = seeded().await;
    let replay = ReplayId(started(&app).await);
    app.replays.test_corrupt_keys(&replay).await;
    for who in [VIEWER, DATA_VIEWER] {
        let reply = app.get(who, &one(&replay.0)).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["keys"], "the stored keys do not decode");
        assert_eq!(reply.body["key_count"], Json::Null);
        let list = app.get(who, LIST).await;
        assert_eq!(list.body[0]["keys"], "the stored keys do not decode");
    }
    let reply = app.post(OPERATOR, &cancel_path(&replay.0), "{}").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["state"], "cancelled");
}

#[tokio::test]
async fn cancel_is_audited_once_and_idempotent() {
    let app = seeded().await;
    let replay = started(&app).await;
    let woken = app.wakes.load(Ordering::SeqCst);
    for _ in 0..2 {
        let reply = app.post(OPERATOR, &cancel_path(&replay), "{}").await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["state"], "cancelled");
        assert_eq!(reply.headers["x-walle-redacted"], "keys");
    }
    assert_eq!(app.wakes.load(Ordering::SeqCst), woken + 1);
    assert!(holds_nothing(&app).await);
    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0].action, "replay.cancel");
    assert_eq!(rows[0].resource, format!("replay:{replay}"));
    assert_eq!(rows[0].status, Some(200));
    assert_eq!(rows[0].params, json!({ "id": replay }));
}

#[tokio::test]
async fn of_two_cancels_at_once_only_one_is_recorded_as_done() {
    let app = seeded().await;
    let replay = started(&app).await;
    let path = cancel_path(&replay);
    let (a, b) = tokio::join!(
        app.post(OPERATOR, &path, "{}"),
        app.post(OPERATOR, &path, "{}")
    );
    for reply in [a, b] {
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["state"], "cancelled");
    }
    let rows = app.audit_rows().await;
    let mut cancels: Vec<_> = rows
        .iter()
        .filter(|r| r.action == "replay.cancel")
        .collect();
    cancels.sort_by_key(|r| r.status);
    let outcomes: Vec<_> = cancels.iter().map(|r| (r.result, r.status)).collect();
    assert_eq!(
        outcomes,
        [
            (AuditResult::Ok, Some(200)),
            (AuditResult::Error, Some(409))
        ],
        "{rows:?}"
    );
    assert!(
        cancels[1]
            .detail
            .as_deref()
            .unwrap()
            .contains("already cancelled"),
        "{rows:?}"
    );
}

#[tokio::test]
async fn a_finished_replay_cannot_be_cancelled_409() {
    let app = seeded().await;
    let done = ReplayId(started(&app).await);
    app.replays.claim_running(&done, 1, 9).await.unwrap();
    app.replays
        .finish(&done, 1, ReplayState::Completed, None)
        .await
        .unwrap();
    let failed = ReplayId(started(&app).await);
    app.replays
        .fail(&failed, ReplayFailure::Fatal("boom".into()))
        .await
        .unwrap();
    for (replay, state) in [(done, "completed"), (failed, "failed")] {
        let reply = app.post(OPERATOR, &cancel_path(&replay.0), "{}").await;
        assert_eq!(reply.status, StatusCode::CONFLICT, "{}", reply.body);
        let detail = reply.body["detail"].as_str().unwrap();
        assert!(
            detail.contains(&format!("replay already {state}")),
            "{detail}"
        );
        assert_eq!(app.audit_rows().await[0].result, AuditResult::Error);
    }
}

#[tokio::test]
async fn a_viewer_reads_but_cannot_start_or_cancel() {
    let app = seeded().await;
    let replay = started(&app).await;
    for who in [VIEWER, DATA_VIEWER] {
        for body in [
            json!({ "since": LONG_AGO, "tables": ["public.orders"], "keys": [{ "id": 987654 }] }),
            json!({ "since": LONG_AGO, "dry_run": true }),
        ] {
            let reply = app.post(who, START, &body.to_string()).await;
            assert_eq!(reply.status, StatusCode::FORBIDDEN, "{}", reply.body);
        }
        let reply = app.post(who, &cancel_path(&replay), "{}").await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN, "{}", reply.body);
        for path in [LIST.to_owned(), one(&replay)] {
            assert_eq!(app.get(who, &path).await.status, StatusCode::OK);
        }
    }
    assert_eq!(stored(&app).await.len(), 1);
    assert_eq!(stored(&app).await[0].state, ReplayState::Pending);
    let rows = app.audit_rows().await;
    let denied: Vec<_> = rows
        .iter()
        .filter(|r| r.result == AuditResult::Denied)
        .collect();
    assert_eq!(denied.len(), 6);
    assert!(!format!("{rows:?}").contains("987654"), "{rows:?}");
    // A cancelled one is no way around it.
    app.post(OPERATOR, &cancel_path(&replay), "{}").await;
    let reply = app.post(VIEWER, &cancel_path(&replay), "{}").await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN, "{}", reply.body);
}

#[tokio::test]
async fn a_dry_run_is_refused_as_a_start_is() {
    for (body, expected) in [
        (
            json!({ "since": LONG_AGO, "tables": ["public.orders"], "keys": [{ "id": "x987654" }] }),
            "bad replay keys",
        ),
        (
            json!({ "since": LONG_AGO, "keys": [{ "id": 987654 }] }),
            "bad replay keys",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["public.nope"] }),
            "has shown no change",
        ),
        (
            json!({ "since": LONG_AGO, "tables": ["public.secret"] }),
            "does not select",
        ),
    ] {
        let app = seeded().await;
        let mut answers = Vec::new();
        for dry_run in [false, true] {
            let mut body = body.clone();
            body["dry_run"] = dry_run.into();
            let reply = start(&app, body).await;
            assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{}", reply.body);
            assert_eq!(reply.body["code"], "invalid_replay");
            assert!(!reply.body.to_string().contains("987654"), "{}", reply.body);
            answers.push(reply.body["detail"].as_str().unwrap().to_owned());
        }
        assert!(answers[0].contains(expected), "{answers:?}");
        assert_eq!(answers[0], answers[1]);
        assert!(stored(&app).await.is_empty());
        assert!(holds_nothing(&app).await);
    }
}

/// A refusal for too many tables or ranges does not fill the audit log with them.
#[tokio::test]
async fn an_oversized_list_is_audited_as_its_count() {
    let app = seeded().await;
    let tables = vec![json!("public.items"); 101];
    start(&app, json!({ "since": LONG_AGO, "tables": tables })).await;
    let ranges = vec![json!({ "partition": 0, "from": 0 }); 1025];
    start(&app, json!({ "ranges": ranges })).await;
    let rows = app.audit_rows().await;
    assert_eq!(rows[1].params["tables"], json!({ "count": 101 }));
    assert_eq!(rows[0].params["ranges"], json!({ "count": 1025 }));
}

#[tokio::test]
async fn a_start_whose_answer_is_lost_says_to_check_the_list() {
    let app = seeded().await;
    app.replays.test_lose_create_answers();
    let reply = start(&app, json!({ "since": LONG_AGO })).await;
    assert_eq!(
        reply.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        reply.body
    );
    let detail = reply.body["detail"].as_str().unwrap();
    assert!(detail.contains("may have been created"), "{detail}");
    assert!(detail.contains("list of replays"), "{detail}");
    assert_eq!(
        app.get(VIEWER, LIST).await.body.as_array().unwrap().len(),
        1
    );
}

#[tokio::test]
async fn a_create_stands_when_its_progress_cannot_be_read() {
    let app = seeded().await;
    app.log.test_fail_usage();
    let reply = start(&app, json!({ "since": LONG_AGO })).await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    assert_eq!(reply.body["held_entries"], Json::Null);
    assert_eq!(reply.body["held_bytes"], Json::Null);
    assert_eq!(stored(&app).await.len(), 1);
    assert_eq!(app.audit_rows().await[0].result, AuditResult::Ok);
    // A read that has nothing but the progress to give says it cannot.
    let reply = app.get(VIEWER, &one(&stored(&app).await[0].id.0)).await;
    assert_eq!(
        reply.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        reply.body
    );
}

#[tokio::test]
async fn an_audit_write_that_fails() {
    // Before the change: nothing is done.
    let app = seeded().await;
    app.audit.test_fail_begin();
    let reply = start(&app, json!({ "since": LONG_AGO })).await;
    assert_eq!(
        reply.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        reply.body
    );
    assert_eq!(reply.body["detail"], "audit log unavailable");
    assert!(stored(&app).await.is_empty());
    assert!(holds_nothing(&app).await);
    // After it: the change stands, and so does its answer.
    let app = seeded().await;
    app.audit.test_fail_finish();
    let replay = started(&app).await;
    let reply = app.post(OPERATOR, &cancel_path(&replay), "{}").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let rows = app.audit_rows().await;
    assert!(
        rows.iter().all(|r| r.result == AuditResult::Started),
        "{rows:?}"
    );
}

#[tokio::test]
async fn a_cancel_needs_no_read_once_it_has_committed() {
    let app = seeded().await;
    let replay = started(&app).await;
    let woken = app.wakes.load(Ordering::SeqCst);
    app.replays.test_fail_reads_after_cancel();
    let reply = app.post(OPERATOR, &cancel_path(&replay), "{}").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["state"], "cancelled");
    assert_eq!(reply.body["ranges"][0]["cursor"], 0);
    assert_eq!(app.wakes.load(Ordering::SeqCst), woken + 1);
    let row = &app.audit_rows().await[0];
    assert_eq!((row.result, row.status), (AuditResult::Ok, Some(200)));
}

#[tokio::test]
async fn a_repeated_cancel_counts_against_the_rate_limit() {
    let app = seeded().await;
    let replay = started(&app).await;
    let path = cancel_path(&replay);
    let mut limited = false;
    for _ in 0..200 {
        let reply = app.post(OPERATOR, &path, "{}").await;
        match reply.status {
            StatusCode::OK => {}
            StatusCode::TOO_MANY_REQUESTS => {
                limited = true;
                break;
            }
            other => panic!("{other}: {}", reply.body),
        }
    }
    assert!(limited);
    let rows = app.audit_rows().await;
    assert_eq!(
        rows.iter().filter(|r| r.action == "replay.cancel").count(),
        1
    );
}

#[tokio::test]
async fn a_replay_that_ends_under_a_read_is_shown_ended() {
    for list in [false, true] {
        let app = seeded().await;
        let replay = started(&app).await;
        app.replays.test_cancel_after_next_read();
        let reply = match list {
            true => app.get(VIEWER, LIST).await,
            false => app.get(VIEWER, &one(&replay)).await,
        };
        let body = if list { &reply.body[0] } else { &reply.body };
        assert_eq!(body["state"], "cancelled", "{body}");
        assert_eq!(body["ranges"][0]["cursor"], 0, "{body}");
        assert_eq!(body["held_entries"], 0);
    }
}

#[tokio::test]
async fn resolves_take_turns_and_a_dry_run_ends_with_its_request() {
    let app = seeded().await;
    let permits = app.resolves.available_permits();
    assert!((1..=4).contains(&permits), "{permits}");
    let taken = app
        .resolves
        .clone()
        .acquire_many_owned(permits as u32)
        .await
        .unwrap();
    let body = json!({ "since": LONG_AGO, "dry_run": true });
    let waiting = tokio::time::timeout(Duration::from_millis(200), start(&app, body.clone()));
    assert!(waiting.await.is_err(), "it waits for its turn");
    // The request is gone, so the dry run ends without its turn.
    let mut row = app.audit_rows().await.remove(0);
    for _ in 0..100 {
        if row.result != AuditResult::Started {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        row = app.audit_rows().await.remove(0);
    }
    assert_eq!((row.result, row.status), (AuditResult::Error, Some(503)));
    drop(taken);
    assert_eq!(start(&app, body).await.status, StatusCode::OK);
}

/// A start whose request is gone before anything was created creates nothing later: whoever sent it
/// may have sent another by then.
#[tokio::test]
async fn a_start_whose_request_ended_creates_nothing() {
    let app = seeded().await;
    let permits = app.resolves.available_permits() as u32;
    let taken = app.resolves.clone().acquire_many_owned(permits).await;
    let body = json!({ "since": LONG_AGO });
    let waiting = tokio::time::timeout(Duration::from_millis(200), start(&app, body.clone()));
    assert!(waiting.await.is_err(), "it waits for its turn");
    drop(taken);
    let mut row = app.audit_rows().await.remove(0);
    for _ in 0..100 {
        if row.result != AuditResult::Started {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        row = app.audit_rows().await.remove(0);
    }
    assert_eq!((row.result, row.status), (AuditResult::Error, Some(503)));
    let detail = row.detail.unwrap();
    assert!(detail.contains("nothing was started"), "{detail}");
    assert!(stored(&app).await.is_empty());
    assert!(holds_nothing(&app).await);
    assert_eq!(app.wakes.load(Ordering::SeqCst), 0);
    assert_eq!(start(&app, body).await.status, StatusCode::CREATED);
}

/// Where the route decides where a target's replay goes, its views say so, as the preview does.
#[tokio::test]
async fn a_replay_says_when_the_route_decides_where_changes_go() {
    let app = seeded().await;
    for (target, routed_by) in [
        (Some("routed"), json!(["topic"])),
        (Some("warehouse"), json!([])),
        (None, json!([])),
    ] {
        let reply = start(&app, json!({ "since": LONG_AGO, "target": target })).await;
        assert_eq!(reply.body["routed_by"], routed_by, "{}", reply.body);
        let shown = app.get(VIEWER, &one(&id(&reply))).await.body;
        assert_eq!(shown["routed_by"], routed_by);
        let list = app.get(VIEWER, LIST).await.body;
        assert_eq!(list[0]["routed_by"], routed_by);
    }
}

/// The web UI's types come from this: a key is an object of any values.
#[test]
fn a_keys_items_are_free_objects() {
    let document = serde_json::to_value(walle_api::openapi::document()).unwrap();
    let keys = &document["components"]["schemas"]["StartReplayRequest"]["properties"]["keys"];
    assert_eq!(keys["items"]["type"], "object", "{keys}");
    assert!(
        keys["items"].get("additionalProperties").is_some(),
        "{keys}"
    );
}

#[tokio::test]
async fn a_replay_that_ends_under_a_filtered_list_is_left_out() {
    let app = seeded().await;
    let replay = ReplayId(started(&app).await);
    app.replays.claim_running(&replay, 1, 9).await.unwrap();
    app.replays.test_cancel_after_next_read();
    let reply = app.get(VIEWER, &format!("{LIST}?state=running")).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body, json!([]));
}

/// A key typed into `tables` or `target` is not kept: the audit log records only tables that read
/// as `schema.table` and targets the config has.
#[tokio::test]
async fn an_invalid_table_or_target_is_not_recorded() {
    let app = seeded().await;
    let body = json!({
        "since": LONG_AGO,
        "tables": ["public.orders", "s3cretkey", "{\"id\":\"s3cretkey.5\"}"],
        "keys": [{ "id": 1 }],
    });
    let reply = start(&app, body).await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{}", reply.body);
    let reply = start(
        &app,
        json!({ "since": LONG_AGO, "tables": ["s3cretkey"], "keys": [{}] }),
    )
    .await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{}", reply.body);
    let reply = start(&app, json!({ "since": LONG_AGO, "target": "s3cretkey" })).await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
    // Newest first.
    let mut rows = app.audit_rows().await;
    rows.reverse();
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[0].params["tables"],
        json!(["public.orders", "<invalid>", "<invalid>"])
    );
    assert_eq!(
        rows[1].params["keys"],
        json!({ "count": 1, "table": "<invalid>" })
    );
    assert_eq!(rows[2].params["target"], "<invalid>");
    let recorded = format!("{rows:?}");
    assert!(!recorded.contains("s3cretkey"), "{recorded}");
}

/// Neither a time that does not parse, an unknown pipeline nor an id that is no replay id is
/// kept in the parameters or the detail: a key can be typed in any of them. The resource keeps
/// the start of the two names.
#[tokio::test]
async fn what_is_typed_in_the_wrong_place_is_not_recorded() {
    let app = seeded().await;
    let long = "s3cretkey".repeat(5);
    let kept = &long[..32];
    let body = json!({ "since": long, "until": long });
    let reply = start(&app, body).await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{}", reply.body);
    let body = json!({ "since": LONG_AGO }).to_string();
    let reply = app
        .post(
            OPERATOR,
            &format!("/api/v1/pipelines/{long}/replays"),
            &body,
        )
        .await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
    assert_eq!(reply.body["id"], long, "the caller is told what it asked");
    let reply = app.post(OPERATOR, &cancel_path(&long), "{}").await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
    let reply = app.post(VIEWER, &cancel_path(&long), "{}").await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN, "{}", reply.body);
    let mut rows = app.audit_rows().await;
    rows.reverse();
    assert_eq!(rows.len(), 4);
    for row in &rows {
        let mut row = row.clone();
        row.resource.clear();
        let recorded = format!("{row:?}");
        assert!(!recorded.contains("s3cretkey"), "{recorded}");
    }
    assert_eq!(rows[0].params["since"], "<invalid>");
    assert_eq!(rows[0].params["until"], "<invalid>");
    assert_eq!(rows[1].resource, format!("pipeline:{kept}"));
    assert_eq!(rows[1].params["pipeline"], "<invalid>");
    assert_eq!(rows[2].resource, format!("replay:{kept}"));
    assert_eq!(rows[2].params["id"], "<invalid>");
    assert_eq!(rows[3].resource, format!("replay:{kept}"));
}

#[tokio::test]
async fn a_cancel_the_store_could_not_answer_says_so() {
    let app = seeded().await;
    let id = started(&app).await;
    app.replays.test_lose_cancel_answers();
    let reply = app.post(OPERATOR, &cancel_path(&id), "{}").await;
    assert_eq!(
        reply.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        reply.body
    );
    let detail = reply.body["detail"].as_str().unwrap();
    assert!(
        detail.contains("whether the replay was cancelled is unknown"),
        "{detail}"
    );
}
