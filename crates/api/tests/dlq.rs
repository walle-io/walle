//! `/api/v1/pipelines/{pipeline}/dlq` through the shipped router, on memory stores, with a
//! token per role.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use argon2::PasswordHasher as _;
use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use opentelemetry::metrics::MeterProvider as _;
use tower::ServiceExt as _;
use walle_api::catalog::{Catalog, PipelineDescription, PipelineEntry};
use walle_api::config::ApiConfig;
use walle_api::ops::dlq::exhausted_skip_warning;
use walle_api::state::{ApiState, InstanceInfo, Stores};
use walle_core::Row;
use walle_core::audit::{AuditEvent, AuditFilter, AuditResult, AuditStore as _};
use walle_core::log::Offset;
use walle_core::parking::{
    ErrorInfo, ErrorKind, NewParked, ParkedFilter, ParkedStatus, ParkingStore as _,
};
use walle_core::value::Value;
use walle_testkit::{MemoryAudit, MemoryParking};

/// A column value of the first entry's change, which must never reach the audit log.
const SECRET: &str = "ada@example.com";

/// The callers, by token id.
const VIEWER: &str = "viewer";
const DATA_VIEWER: &str = "data-viewer";
const OPERATOR: &str = "operator";

struct App {
    router: Router,
    state: ApiState,
    parking: Arc<MemoryParking>,
    audit: Arc<MemoryAudit>,
    /// Token id to bearer token.
    tokens: BTreeMap<&'static str, String>,
}

fn pipeline(id: &str, exhausted_skip: bool) -> PipelineEntry {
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
            on_failure: "retry 1s..10m".into(),
            backlog: "max_bytes 10.0 GiB (default)".into(),
            on_transform_error: "dead".into(),
            initial_snapshot: false,
            selected_tables: None,
        },
        exhausted_skip,
        replay_targets: Default::default(),
        limits: walle_core::retention::BacklogLimits::default(),
        transform: Arc::new(walle_transform::Transform::identity()),
    }
}

/// A token for `id` and its Argon2id hash at the lowest cost, so the tests stay fast.
fn token(id: &str) -> (String, String) {
    let token = format!("walle.{id}.secret-of-{id}");
    let argon2 = argon2::Argon2::new(
        argon2::Algorithm::Argon2id,
        argon2::Version::V0x13,
        argon2::Params::new(8, 1, 1, None).unwrap(),
    );
    let hash = argon2.hash_password(token.as_bytes()).unwrap().to_string();
    (token, hash)
}

fn entry(offset: u64, key: &[u8], status: ParkedStatus, info: ErrorInfo) -> NewParked {
    let mut change = walle_testkit::change("main", 1000 + offset, offset as i64);
    change.after = Some(Row(vec![
        Value::Int(offset as i64),
        Value::Text(SECRET.into()),
    ]));
    NewParked {
        partition: (offset % 2) as u32,
        log_offset: Offset(offset),
        group_key: bytes::Bytes::copy_from_slice(key),
        change,
        status,
        attempts: 2,
        next_attempt_at: None,
        last_error: Some(format!("webhook returned {:?}: {SECRET}", info.status)),
        error_info: info,
    }
}

/// `orders` holds ids 1 (retrying, a 503), 2 (dead, a 400) and 3 (dead, never failed);
/// `skippy` (`exhausted: skip`) holds id 4 (dead).
async fn app() -> App {
    let parking = Arc::new(MemoryParking::new());
    let retryable = ErrorInfo {
        kind: ErrorKind::Retryable,
        status: Some(503),
    };
    let fatal = ErrorInfo {
        kind: ErrorKind::Fatal,
        status: Some(400),
    };
    let never = NewParked {
        last_error: None,
        ..entry(2, b"k3", ParkedStatus::Dead, ErrorInfo::default())
    };
    parking
        .park(
            "orders",
            vec![
                entry(0, b"k1", ParkedStatus::Retrying, retryable),
                entry(1, b"k2", ParkedStatus::Dead, fatal),
                never,
            ],
            1_700_000_000_000_000,
            None,
        )
        .await
        .unwrap();
    parking
        .park(
            "skippy",
            vec![entry(0, b"k1", ParkedStatus::Dead, fatal)],
            1_700_000_000_000_000,
            None,
        )
        .await
        .unwrap();

    let mut tokens = BTreeMap::new();
    let mut entries = Vec::new();
    for (id, role, data) in [
        (VIEWER, "viewer", false),
        (DATA_VIEWER, "viewer", true),
        (OPERATOR, "operator", false),
    ] {
        let (token, hash) = token(id);
        let permissions = if data { "[\"data:read\"]" } else { "[]" };
        entries.push(format!(
            "{{ id: {id}, hash: \"{hash}\", role: {role}, permissions: {permissions} }}"
        ));
        tokens.insert(id, token);
    }
    let yaml = format!(
        "listen: \"0.0.0.0:8464\"\nauth: {{ methods: [tokens], tokens: [{}] }}",
        entries.join(", ")
    );
    let config: ApiConfig = serde_saphyr::from_str(&yaml).unwrap();
    config.validate().unwrap();
    let audit = Arc::new(MemoryAudit::new());
    let state = ApiState::new(
        &config,
        Catalog::new(
            Vec::new(),
            vec![pipeline("orders", false), pipeline("skippy", true)],
            b"{}",
        ),
        InstanceInfo::new("test", vec!["api".into()]),
        opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle"),
        Stores {
            audit: audit.clone(),
            parking: parking.clone(),
            ..Stores::memory()
        },
    )
    .unwrap();
    let router = walle_api::trace::layers(
        walle_api::openapi::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    );
    App {
        router,
        state,
        parking,
        audit,
        tokens,
    }
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: serde_json::Value,
}

impl App {
    async fn call(&self, who: &str, method: Method, path: &str, body: Option<&str>) -> Reply {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {}", self.tokens[who]));
        if body.is_some() {
            request = request.header("content-type", "application/json");
        }
        let mut request = request
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_owned())))
            .unwrap();
        let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
        request.extensions_mut().insert(ConnectInfo(peer));
        let response = self.router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        Reply {
            status,
            headers,
            body,
        }
    }

    async fn get(&self, who: &str, path: &str) -> Reply {
        self.call(who, Method::GET, path, None).await
    }

    async fn post(&self, who: &str, path: &str, body: &str) -> Reply {
        self.call(who, Method::POST, path, Some(body)).await
    }

    async fn audit_rows(&self) -> Vec<AuditEvent> {
        self.audit
            .list(AuditFilter {
                after: None,
                limit: 100,
                actor: None,
                action: None,
            })
            .await
            .unwrap()
    }

    async fn ids(&self, pipeline: &str) -> Vec<i64> {
        let filter = ParkedFilter {
            status: None,
            partition: None,
            after: None,
            limit: 100,
        };
        let entries = self.parking.list(pipeline, filter).await.unwrap();
        entries.into_iter().map(|e| e.id).collect()
    }
}

const DLQ: &str = "/api/v1/pipelines/orders/dlq";

fn redacted(reply: &Reply) -> Option<&str> {
    reply
        .headers
        .get("x-walle-redacted")
        .map(|v| v.to_str().unwrap())
}

#[tokio::test]
async fn viewer_lists_without_key_change_and_error_text() {
    let app = app().await;
    let reply = app.get(VIEWER, DLQ).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(redacted(&reply), Some("last_error,key,change"));
    let items = reply.body["items"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    let first = items[0].as_object().unwrap();
    assert_eq!(first["id"], 1);
    assert_eq!(first["status"], "retrying");
    assert_eq!(first["error_kind"], "retryable");
    assert_eq!(first["error_status"], 503);
    assert_eq!(first["attempts"], 2);
    assert_eq!(first["created_at"], "2023-11-14T22:13:20.000000Z");
    for absent in ["last_error", "key", "change"] {
        assert!(!first.contains_key(absent), "{absent} in {first:?}");
    }
    assert_eq!(items[1]["error_kind"], "fatal");
    assert_eq!(items[1]["error_status"], 400);
    assert_eq!(items[2]["error_kind"], "unknown");
    assert_eq!(items[2]["error_status"], serde_json::Value::Null);
    assert!(!reply.body.to_string().contains(SECRET), "{}", reply.body);

    let one = app.get(VIEWER, &format!("{DLQ}/2")).await;
    assert_eq!(one.status, 200, "{}", one.body);
    assert_eq!(redacted(&one), Some("last_error,key,change"));
    assert_eq!(one.body["error_kind"], "fatal");
    assert!(one.body.get("last_error").is_none(), "{}", one.body);
    assert!(one.body.get("change").is_none(), "{}", one.body);

    app.post(OPERATOR, &format!("{DLQ}/skip"), r#"{"ids":[2]}"#)
        .await;
    let tombstones = app.get(VIEWER, &format!("{DLQ}/tombstones")).await;
    assert_eq!(tombstones.status, 200, "{}", tombstones.body);
    assert_eq!(redacted(&tombstones), Some("key"));
    let t = &tombstones.body[0];
    assert_eq!(t["reason"], "skipped_by_operator");
    assert_eq!(t["offset"], 1);
    assert!(t.get("key").is_none(), "{t}");
}

#[tokio::test]
async fn data_read_sees_key_and_change() {
    let app = app().await;
    let reply = app.get(DATA_VIEWER, DLQ).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(redacted(&reply), None);
    let first = &reply.body["items"][0];
    assert_eq!(first["key"], "6b31");
    assert_eq!(
        first["last_error"],
        format!("webhook returned Some(503): {SECRET}")
    );
    assert_eq!(first["error_kind"], "retryable");
    // Payload v1: rows are objects keyed by column name (positional without a schema).
    assert_eq!(first["change"]["op"], "insert", "{first}");
    assert_eq!(first["change"]["after"]["2"]["v"], SECRET, "{first}");
    // Present, and null, for an entry that never failed.
    let never = reply.body["items"][2].as_object().unwrap();
    assert_eq!(never["last_error"], serde_json::Value::Null);

    let one = app.get(DATA_VIEWER, &format!("{DLQ}/1")).await;
    assert_eq!(redacted(&one), None);
    assert_eq!(one.body["key"], "6b31");

    app.post(OPERATOR, &format!("{DLQ}/discard"), r#"{"ids":[1]}"#)
        .await;
    let tombstones = app.get(DATA_VIEWER, &format!("{DLQ}/tombstones")).await;
    assert_eq!(redacted(&tombstones), None);
    assert_eq!(tombstones.body[0]["key"], "6b31");
    assert_eq!(tombstones.body[0]["reason"], "discarded_by_operator");
}

#[tokio::test]
async fn pagination_with_next_after() {
    let app = app().await;
    let page = app.get(VIEWER, &format!("{DLQ}?limit=2")).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let ids: Vec<_> = page.body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [1, 2]);
    assert_eq!(page.body["next_after"], 2);

    let last = app.get(VIEWER, &format!("{DLQ}?limit=2&after=2")).await;
    assert_eq!(last.body["items"].as_array().unwrap().len(), 1);
    assert_eq!(last.body["items"][0]["id"], 3);
    assert_eq!(last.body["next_after"], serde_json::Value::Null);

    // An exact fit is the last page too.
    let all = app.get(VIEWER, &format!("{DLQ}?limit=3")).await;
    assert_eq!(all.body["next_after"], serde_json::Value::Null);

    let filtered = app
        .get(VIEWER, &format!("{DLQ}?status=dead&partition=1"))
        .await;
    assert_eq!(filtered.body["items"].as_array().unwrap().len(), 1);
    assert_eq!(filtered.body["items"][0]["id"], 2);

    for bad in ["limit=0", "limit=1001", "status=gone"] {
        let reply = app.get(VIEWER, &format!("{DLQ}?{bad}")).await;
        assert_eq!(reply.status, 400, "{bad}: {}", reply.body);
        assert_eq!(
            reply.headers["content-type"], "application/problem+json",
            "{bad}"
        );
    }
}

#[tokio::test]
async fn viewer_cannot_retry_403_and_denied_is_audited() {
    let app = app().await;
    // A viewer may not change the DLQ, with or without data:read.
    for (who, actor) in [(VIEWER, "token:viewer"), (DATA_VIEWER, "token:data-viewer")] {
        for (path, body) in [
            ("retry", r#"{"all_dead":true}"#),
            ("skip", r#"{"ids":[1]}"#),
            ("discard", r#"{"ids":[1]}"#),
        ] {
            let reply = app.post(who, &format!("{DLQ}/{path}"), body).await;
            assert_eq!(reply.status, 403, "{who} {path}: {}", reply.body);
            assert!(
                reply.body["detail"].as_str().unwrap().contains("operator"),
                "{}",
                reply.body
            );
        }
        assert_eq!(app.ids("orders").await, [1, 2, 3], "{who}: nothing changed");
        let rows = app.audit_rows().await;
        let rows: Vec<_> = rows.iter().filter(|r| r.actor == actor).collect();
        assert_eq!(rows.len(), 3, "{who}");
        let actions: Vec<&str> = rows.iter().rev().map(|r| r.action.as_str()).collect();
        assert_eq!(actions, ["retry_dlq", "skip_dlq", "discard_dlq"]);
        for row in &rows {
            assert_eq!(row.result, AuditResult::Denied);
            assert_eq!(row.status, Some(403));
            assert_eq!(row.resource, "pipeline:orders");
        }
    }
    assert_eq!(app.audit_rows().await.len(), 6);
}

/// Denials spend the caller's mutation budget: beyond the burst a viewer gets `429` and no
/// audit row, so it cannot flood the audit log; a denied row keeps an id list's count only.
#[tokio::test]
async fn denied_mutations_are_rate_limited_and_rows_bounded() {
    let app = app().await;
    let burst = ApiConfig::default().rate_limit.mutation_burst as usize;
    let ids: Vec<i64> = (1..=500).collect();
    let body = serde_json::json!({ "ids": ids }).to_string();
    let mut statuses = Vec::new();
    for _ in 0..burst + 5 {
        let reply = app.post(VIEWER, &format!("{DLQ}/discard"), &body).await;
        statuses.push(reply.status.as_u16());
        if reply.status == 429 {
            assert!(
                reply.headers.contains_key("retry-after"),
                "{:?}",
                reply.headers
            );
        }
    }
    assert_eq!(statuses[..burst], vec![403; burst], "{statuses:?}");
    assert_eq!(statuses[burst..], vec![429; 5], "{statuses:?}");

    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), burst);
    for row in &rows {
        assert_eq!(row.result, AuditResult::Denied);
        assert_eq!(
            row.params,
            serde_json::json!({ "target": "ids", "count": 500 })
        );
    }
    assert_eq!(app.ids("orders").await, [1, 2, 3], "nothing changed");
}

#[tokio::test]
async fn operator_retry_ids_audited_ok() {
    let app = app().await;
    let reply = app
        .post(OPERATOR, &format!("{DLQ}/retry"), r#"{"ids":[2]}"#)
        .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(
        reply.body,
        serde_json::json!({ "retried": 1, "warnings": [] })
    );
    let two = app.get(VIEWER, &format!("{DLQ}/2")).await;
    assert_eq!(two.body["status"], "retrying");
    assert_eq!(two.body["attempts"], 0);

    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.result, AuditResult::Ok);
    assert_eq!(row.status, Some(200));
    assert_eq!(row.action, "retry_dlq");
    assert_eq!(row.actor, "token:operator");
    assert_eq!(row.resource, "pipeline:orders");
    assert_eq!(
        row.params,
        serde_json::json!({ "target": "ids", "ids": [2], "count": 1 })
    );

    let all_dead = app
        .post(OPERATOR, &format!("{DLQ}/retry"), r#"{"all_dead":true}"#)
        .await;
    assert_eq!(all_dead.body["retried"], 1, "{}", all_dead.body);
    assert_eq!(
        app.audit_rows().await[0].params,
        serde_json::json!({ "target": "all_dead" })
    );
}

#[tokio::test]
async fn retry_needs_exactly_one_target() {
    let app = app().await;
    for body in [r#"{}"#, r#"{"ids":[1],"all_dead":true}"#] {
        let reply = app.post(OPERATOR, &format!("{DLQ}/retry"), body).await;
        assert_eq!(reply.status, 400, "{body}: {}", reply.body);
        assert!(
            reply.body["detail"]
                .as_str()
                .unwrap()
                .contains("exactly one"),
            "{}",
            reply.body
        );
    }
    let unknown = app
        .post(OPERATOR, &format!("{DLQ}/retry"), r#"{"every":true}"#)
        .await;
    assert!(unknown.status.is_client_error(), "{}", unknown.status);
    assert_eq!(unknown.headers["content-type"], "application/problem+json");
    let rows = app.audit_rows().await;
    assert!(
        rows.iter()
            .all(|r| r.result == AuditResult::Error && r.status == Some(400))
    );
}

#[tokio::test]
async fn retry_on_exhausted_skip_returns_warning() {
    let app = app().await;
    let reply = app
        .post(
            OPERATOR,
            "/api/v1/pipelines/skippy/dlq/retry",
            r#"{"all_dead":true}"#,
        )
        .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["retried"], 1);
    assert_eq!(
        reply.body["warnings"],
        serde_json::json!([exhausted_skip_warning("skippy")])
    );
    assert!(
        reply.body["warnings"][0]
            .as_str()
            .unwrap()
            .contains("out of order")
    );
}

#[tokio::test]
async fn discard_all_requires_confirm() {
    let app = app().await;
    let reply = app
        .post(OPERATOR, &format!("{DLQ}/discard"), r#"{"all":true}"#)
        .await;
    assert_eq!(reply.status, 400, "{}", reply.body);
    assert!(
        reply.body["detail"].as_str().unwrap().contains("confirm"),
        "{}",
        reply.body
    );
    assert_eq!(app.ids("orders").await, [1, 2, 3]);
    let reply = app
        .post(
            OPERATOR,
            &format!("{DLQ}/discard"),
            r#"{"all":true,"confirm":false}"#,
        )
        .await;
    assert_eq!(reply.status, 400, "{}", reply.body);

    let reply = app
        .post(
            OPERATOR,
            &format!("{DLQ}/discard"),
            r#"{"all":true,"confirm":true}"#,
        )
        .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["discarded"], 3);
    assert!(app.ids("orders").await.is_empty());
    assert_eq!(
        app.ids("skippy").await.len(),
        1,
        "other pipelines keep theirs"
    );
    assert_eq!(
        app.audit_rows().await[0].params,
        serde_json::json!({ "target": "all" })
    );
}

#[tokio::test]
async fn skip_unknown_id_counts_zero() {
    let app = app().await;
    // 4 belongs to another pipeline; 999 to none.
    let reply = app
        .post(OPERATOR, &format!("{DLQ}/skip"), r#"{"ids":[4,999]}"#)
        .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body, serde_json::json!({ "skipped": 0 }));
    assert_eq!(app.ids("skippy").await, [4]);
    assert_eq!(app.audit_rows().await[0].result, AuditResult::Ok);
}

#[tokio::test]
async fn unknown_pipeline_404() {
    let app = app().await;
    for path in [
        "/api/v1/pipelines/nope/dlq",
        "/api/v1/pipelines/nope/dlq/1",
        "/api/v1/pipelines/nope/dlq/tombstones",
    ] {
        let reply = app.get(VIEWER, path).await;
        assert_eq!(reply.status, 404, "{path}: {}", reply.body);
        assert_eq!(reply.body["kind"], "pipeline", "{path}: {}", reply.body);
        assert_eq!(reply.body["id"], "nope", "{path}: {}", reply.body);
    }
    // An entry of another pipeline is not found in this one.
    let reply = app.get(VIEWER, &format!("{DLQ}/4")).await;
    assert_eq!(reply.status, 404, "{}", reply.body);
    assert_eq!(reply.body["kind"], "parked entry");
    assert_eq!(reply.body["id"], "4");

    let reply = app
        .post(
            OPERATOR,
            "/api/v1/pipelines/nope/dlq/retry",
            r#"{"all_dead":true}"#,
        )
        .await;
    assert_eq!(reply.status, 404, "{}", reply.body);
    assert_eq!(reply.body["kind"], "pipeline");
    let row = &app.audit_rows().await[0];
    assert_eq!(row.result, AuditResult::Error);
    assert_eq!(row.status, Some(404));
}

#[tokio::test]
async fn audit_params_contain_no_payload() {
    let app = app().await;
    app.post(OPERATOR, &format!("{DLQ}/retry"), r#"{"ids":[1]}"#)
        .await;
    app.post(OPERATOR, &format!("{DLQ}/skip"), r#"{"ids":[1]}"#)
        .await;
    app.post(OPERATOR, &format!("{DLQ}/discard"), r#"{"all_dead":true}"#)
        .await;
    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), 3);
    for row in rows {
        assert_eq!(row.result, AuditResult::Ok, "{row:?}");
        let stored = format!("{:?} {:?}", row.params, row.detail);
        assert!(!stored.contains(SECRET), "{stored}");
        assert!(!stored.contains("webhook returned"), "{stored}");
        assert!(!stored.contains("6b31"), "no keys: {stored}");
        let keys: Vec<&String> = row.params.as_object().unwrap().keys().collect();
        assert!(
            keys.iter()
                .all(|k| ["target", "ids", "count"].contains(&k.as_str())),
            "{keys:?}"
        );
    }
}

#[tokio::test]
async fn chunked_body_over_limit_is_413() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let app = app().await;
    let bound = walle_api::server::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let server = walle_api::server::serve(bound, app.state.clone());
    let mut stream = tokio::net::TcpStream::connect(server.addr()).await.unwrap();
    let head = format!(
        "POST {DLQ}/skip HTTP/1.1\r\nhost: localhost\r\nauthorization: Bearer {}\r\n\
         content-type: application/json\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
        app.tokens[OPERATOR]
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    // 80 KiB of `{"ids":[1,1,...]}` in 1 KiB chunks, with no content-length to check up front.
    let mut body = String::from("{\"ids\":[1");
    while body.len() < 80 * 1024 {
        body.push_str(",1");
    }
    body.push_str("]}");
    for chunk in body.as_bytes().chunks(1024) {
        let frame = [format!("{:x}\r\n", chunk.len()).as_bytes(), chunk, b"\r\n"].concat();
        if stream.write_all(&frame).await.is_err() {
            break; // the server may answer and close before the whole body is sent
        }
    }
    let _ = stream.write_all(b"0\r\n\r\n").await;
    let mut response = Vec::new();
    let _ = stream.read_to_end(&mut response).await;
    let response = String::from_utf8_lossy(&response);
    assert!(response.starts_with("HTTP/1.1 413"), "{response}");
    assert!(
        response
            .to_ascii_lowercase()
            .contains("content-type: application/problem+json"),
        "{response}"
    );
    assert_eq!(app.ids("orders").await, [1, 2, 3]);
    server.stop().await;
}
