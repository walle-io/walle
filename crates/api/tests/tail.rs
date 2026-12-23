//! `GET /api/v1/pipelines/{pipeline}/tail` (D20) on a bound server over memory stores, reading
//! the event stream as a client does.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use argon2::PasswordHasher as _;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::Request;
use opentelemetry::metrics::MeterProvider as _;
use tokio_stream::StreamExt as _;
use tower::ServiceExt as _;
use walle_api::catalog::{
    Catalog, PipelineDescription, PipelineEntry, SourceDescription, SourceEntry,
};
use walle_api::config::ApiConfig;
use walle_api::server::ApiServer;
use walle_api::state::{ApiState, InstanceInfo, Stores};
use walle_core::log::{LogStore as _, WriterLease};
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_core::{Change, Op, Origin, Position, Row, SourceId, Value};
use walle_testkit::{MemoryLog, MemorySchemaRegistry};
use walle_transform::{ColumnRule, ExplodeSpec, Transform, TransformConfig};

/// Viewer without `data:read`.
const VIEWER: &str = "viewer";
/// Admin without `data:read`.
const ADMIN: &str = "admin";
/// Viewer with `data:read`.
const READER: &str = "reader";

/// How long a test waits for an event.
const WAIT: Duration = Duration::from_secs(5);

struct Tail {
    server: ApiServer,
    base: String,
    state: ApiState,
    log: Arc<MemoryLog>,
    tokens: BTreeMap<&'static str, String>,
    client: reqwest::Client,
    /// The next Postgres position appended.
    lsn: u64,
}

fn source(id: &str) -> SourceEntry {
    SourceEntry {
        description: SourceDescription {
            id: id.into(),
            connection: "postgres://db/app".into(),
            publication: "walle".into(),
            slot: "walle".into(),
            initial_snapshot: false,
            published_tables: None,
            namespace: None,
        },
    }
}

fn pipeline(id: &str, source: &str, transform: Transform) -> PipelineEntry {
    PipelineEntry {
        description: PipelineDescription {
            id: id.into(),
            source: source.into(),
            sink_kind: "webhook".into(),
            delivery: "at_least_once".into(),
            tables_include: None,
            tables_exclude: Vec::new(),
            ops: vec!["insert".into(), "update".into(), "delete".into()],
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
        exhausted_skip: false,
        replay_targets: Default::default(),
        limits: walle_core::retention::BacklogLimits::default(),
        transform: Arc::new(transform),
    }
}

/// `orders`: paid rows only, without `secret`.
fn paid_without_secret() -> Transform {
    let config = TransformConfig {
        filter: Some("after.status == 'paid'".into()),
        columns: vec![ColumnRule {
            tables: vec!["public.orders".into()],
            include: None,
            exclude: vec!["secret".into()],
            rename: BTreeMap::new(),
            ..Default::default()
        }],
        ..TransformConfig::default()
    };
    Transform::compile(&config, &[]).unwrap()
}

/// `lines`: each `public.items` row fanned out to two outputs, `line` `a` and `b`.
fn two_lines() -> Transform {
    let config = TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.items".into()],
            explode: Some(ExplodeSpec {
                expr: "['a', 'b']".into(),
                r#as: "line".into(),
            }),
            ..Default::default()
        }],
        ..TransformConfig::default()
    };
    Transform::compile(&config, &[]).unwrap()
}

fn catalog() -> Catalog {
    Catalog::new(
        vec![source("main"), source("other")],
        vec![
            pipeline("orders", "main", paid_without_secret()),
            pipeline("plain", "main", Transform::identity()),
            pipeline("lines", "main", two_lines()),
        ],
        b"{}",
    )
}

/// A token for `id` and its Argon2id hash at the lowest cost.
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

fn column(name: &str, type_name: &str, key: Option<u16>) -> Column {
    Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable: key.is_none(),
        key_ordinal: key,
        source: serde_json::Value::Null,
    }
}

/// Registers `public.orders` (id, status, secret) and `public.items` (id, status) of `main`
/// as version 1.
async fn register_schemas(schemas: &MemorySchemaRegistry) {
    for (table, columns) in [
        (
            "orders",
            vec![
                column("id", "int4", Some(1)),
                column("status", "text", None),
                column("secret", "text", None),
            ],
        ),
        (
            "items",
            vec![
                column("id", "int4", Some(1)),
                column("status", "text", None),
            ],
        ),
    ] {
        let registered = schemas
            .register(NewSchema {
                source_id: SourceId::from("main"),
                namespace: "public".into(),
                table: table.into(),
                columns,
                first_position: Position::postgres(1, 0),
            })
            .await
            .unwrap();
        assert_eq!(registered.version, 1);
    }
}

/// The API on a free loopback port with tokens [`VIEWER`], [`ADMIN`] and [`READER`], and
/// `tail` as the `api.tail` section.
async fn start(tail: &str) -> Tail {
    let log = Arc::new(MemoryLog::new(1));
    let schemas = Arc::new(MemorySchemaRegistry::new());
    register_schemas(&schemas).await;
    let mut tokens = BTreeMap::new();
    let mut entries = Vec::new();
    for (id, role, permissions) in [
        (VIEWER, "viewer", "[]"),
        (ADMIN, "admin", "[]"),
        (READER, "viewer", "[\"data:read\"]"),
    ] {
        let (token, hash) = token(id);
        entries.push(format!(
            "{{ id: {id}, hash: \"{hash}\", role: {role}, permissions: {permissions} }}"
        ));
        tokens.insert(id, token);
    }
    let yaml = format!(
        "listen: \"127.0.0.1:0\"\nauth: {{ methods: [tokens], tokens: [{}] }}\ntail: {tail}",
        entries.join(", ")
    );
    let config: ApiConfig = serde_saphyr::from_str(&yaml).unwrap();
    config.validate().unwrap();
    let state = ApiState::new(
        &config,
        catalog(),
        InstanceInfo::new("test", vec!["api".into()]),
        opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle"),
        Stores {
            logs: Stores::log_of("main", log.clone()),
            retention: log.clone(),
            schemas,
            ..Stores::memory()
        },
    )
    .unwrap();
    let bound = walle_api::server::bind(config.listen).await.unwrap();
    let server = walle_api::server::serve(bound, state.clone());
    Tail {
        base: format!("http://{}", server.addr()),
        server,
        state,
        log,
        tokens,
        client: reqwest::Client::new(),
        lsn: 10,
    }
}

/// A change of `main`'s `public.<table>` with key `id`, `status` and a secret, at `lsn`.
fn change(lsn: u64, table: &str, op: Op, id: i64, status: &str) -> Change {
    let mut row = vec![Value::Int(id), Value::Text(status.into())];
    if table == "orders" {
        row.push(Value::Text(format!("secret-{id}")));
    }
    Change {
        replay: None,
        output_index: 0,
        enriched: None,
        source_id: SourceId::from("main"),
        namespace: "public".into(),
        table: table.into(),
        op,
        key: Row(vec![Value::Int(id)]),
        before: None,
        after: Some(Row(row)),
        changed_cols: None,
        schema_version: 1,
        position: Position::postgres(lsn, 0),
        txn: None,
        origin: Origin::Stream,
        message: None,
        schema: None,
        trace: None,
        route: None,
    }
}

/// One event of the stream, or a comment line.
#[derive(Debug, Default)]
struct SseEvent {
    comment: bool,
    event: Option<String>,
    id: Option<String>,
    data: String,
}

impl SseEvent {
    fn json(&self) -> serde_json::Value {
        serde_json::from_str(&self.data).unwrap()
    }
}

/// Where an event stream's bytes come from.
enum Source {
    /// A response from the bound server.
    Http(reqwest::Response),
    /// A response body of the router itself, read only when the test polls it (no socket
    /// buffers in between).
    Router(axum::body::BodyDataStream),
}

impl Source {
    async fn chunk(&mut self) -> Option<bytes::Bytes> {
        match self {
            Self::Http(response) => response.chunk().await.expect("the stream reads"),
            Self::Router(body) => body.next().await.map(|frame| frame.expect("a frame")),
        }
    }
}

/// An open event stream.
struct Stream {
    response: Source,
    buffer: String,
}

impl Stream {
    /// The next event or comment, or `None` once the stream has ended. Panics after [`WAIT`].
    async fn next_any(&mut self) -> Option<SseEvent> {
        loop {
            if let Some(end) = self.buffer.find("\n\n") {
                let block: String = self.buffer.drain(..end + 2).collect();
                let mut event = SseEvent::default();
                for line in block.lines().filter(|line| !line.is_empty()) {
                    let (field, value) = line.split_once(':').unwrap_or((line, ""));
                    let value = value.strip_prefix(' ').unwrap_or(value);
                    match field {
                        "" => event.comment = true,
                        "event" => event.event = Some(value.into()),
                        "id" => event.id = Some(value.into()),
                        "data" => event.data.push_str(value),
                        other => panic!("unexpected field {other:?} in {block:?}"),
                    }
                }
                return Some(event);
            }
            let chunk = tokio::time::timeout(WAIT, self.response.chunk())
                .await
                .expect("an event within 5 s");
            match chunk {
                Some(bytes) => self.buffer.push_str(std::str::from_utf8(&bytes).unwrap()),
                None => {
                    assert!(self.buffer.is_empty(), "a partial event: {:?}", self.buffer);
                    return None;
                }
            }
        }
    }

    /// The next event, skipping comments.
    async fn next(&mut self) -> Option<SseEvent> {
        loop {
            match self.next_any().await {
                Some(event) if event.comment => continue,
                other => return other,
            }
        }
    }

    /// The next event, which must be a `change`.
    async fn change(&mut self) -> SseEvent {
        let event = self.next().await.expect("a change event");
        assert_eq!(event.event.as_deref(), Some("change"), "{event:?}");
        event
    }
}

impl Tail {
    async fn get(&self, who: &str, path_and_query: &str) -> reqwest::Response {
        self.client
            .get(format!("{}{path_and_query}", self.base))
            .header("authorization", format!("Bearer {}", self.tokens[who]))
            .send()
            .await
            .unwrap()
    }

    /// Opens a stream as [`READER`]; the hub reads from the log's end by the time it returns.
    async fn open(&self, path_and_query: &str) -> Stream {
        let response = self.get(READER, path_and_query).await;
        assert_eq!(response.status(), 200, "{path_and_query}");
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        Stream {
            response: Source::Http(response),
            buffer: String::new(),
        }
    }

    /// Appends changes made by `make(lsn)`, one position each.
    async fn append(&mut self, changes: Vec<Box<dyn FnOnce(u64) -> Change>>) {
        let batch = changes
            .into_iter()
            .map(|make| {
                self.lsn += 1;
                make(self.lsn)
            })
            .collect();
        let lease = WriterLease {
            writer: "test".into(),
            epoch: 1,
        };
        self.log.append(&lease, 0, batch).await.unwrap();
    }

    /// Opens a stream as [`READER`] on the router itself, sharing the server's hub: its body is
    /// read only when the test reads it.
    async fn open_unpolled(&self, path_and_query: &str) -> Stream {
        let mut request = Request::builder()
            .uri(path_and_query)
            .header("authorization", format!("Bearer {}", self.tokens[READER]))
            .body(Body::empty())
            .unwrap();
        let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
        request.extensions_mut().insert(ConnectInfo(peer));
        let response = walle_api::openapi::router(self.state.clone())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "{path_and_query}");
        Stream {
            response: Source::Router(response.into_body().into_data_stream()),
            buffer: String::new(),
        }
    }

    async fn wait_for_streams(&self, open: usize) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while self.state.tail.active_streams() != open {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{} streams open, waiting for {open}",
                self.state.tail.active_streams()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

fn order(
    table: &'static str,
    op: Op,
    id: i64,
    status: &'static str,
) -> Box<dyn FnOnce(u64) -> Change> {
    Box::new(move |lsn| change(lsn, table, op, id, status))
}

fn from_other(id: i64) -> Box<dyn FnOnce(u64) -> Change> {
    Box::new(move |lsn| {
        let mut change = change(lsn, "orders", Op::Insert, id, "paid");
        change.source_id = SourceId::from("other");
        change
    })
}

#[tokio::test]
async fn tail_requires_data_read() {
    let tail = start("{}").await;
    for who in [VIEWER, ADMIN] {
        let response = tail.get(who, "/api/v1/pipelines/orders/tail").await;
        assert_eq!(response.status(), 403, "{who}");
        assert_eq!(
            response.headers()["content-type"],
            "application/problem+json"
        );
        let body: serde_json::Value = response.json().await.unwrap();
        let detail = body["detail"].as_str().unwrap();
        assert!(detail.contains("tail"), "{body}");
        assert!(detail.contains("data:read"), "{body}");
    }
    assert_eq!(tail.state.tail.active_streams(), 0);
    let response = tail.get(READER, "/api/v1/pipelines/nope/tail").await;
    assert_eq!(response.status(), 404);
    let stream = tail.open("/api/v1/pipelines/orders/tail").await;
    assert_eq!(tail.state.tail.active_streams(), 1);
    drop(stream);
    tail.server.stop().await;
}

#[tokio::test]
async fn tail_applies_pipeline_filter_and_columns() {
    let mut tail = start("{}").await;
    // Before the stream opens: never shown.
    tail.append(vec![order("orders", Op::Insert, 9, "paid")])
        .await;
    let mut stream = tail.open("/api/v1/pipelines/orders/tail").await;
    tail.append(vec![
        order("orders", Op::Insert, 1, "paid"),
        order("orders", Op::Insert, 2, "draft"),
        order("orders", Op::Insert, 3, "paid"),
    ])
    .await;
    let mut seen = Vec::new();
    for _ in 0..2 {
        let event = stream.change().await;
        let change = event.json();
        assert_eq!(change["op"], "insert", "{change}");
        assert_eq!(change["table"], "orders", "{change}");
        let after = change["after"].as_object().unwrap();
        assert_eq!(after["status"]["v"], "paid", "{change}");
        assert!(!after.contains_key("secret"), "{change}");
        seen.push((event.id.unwrap(), after["id"]["v"].as_i64().unwrap()));
    }
    // Offset 0 is the change from before the stream; 2 is the draft.
    assert_eq!(seen, [("0-1".to_owned(), 1), ("0-3".to_owned(), 3)]);
    tail.server.stop().await;
}

#[tokio::test]
async fn tail_shows_every_output_of_a_fan_out() {
    let mut tail = start("{}").await;
    let mut stream = tail.open("/api/v1/pipelines/lines/tail?limit=5").await;
    tail.append(vec![
        order("items", Op::Insert, 1, "paid"),
        order("orders", Op::Insert, 2, "paid"),
        order("items", Op::Insert, 3, "paid"),
    ])
    .await;
    let mut seen = Vec::new();
    for _ in 0..5 {
        let event = stream.change().await;
        let change = event.json();
        seen.push((
            event.id.unwrap(),
            change["after"]["id"]["v"].as_i64().unwrap(),
            change["output_index"].as_u64(),
            change["after"]["line"]["v"].as_str().map(str::to_owned),
        ));
    }
    // An `orders` row is not fanned out. The outputs of one entry share its id; `output_index`
    // (only above 0) tells them apart.
    let line = |l: &str| Some(l.to_owned());
    assert_eq!(
        seen,
        [
            ("0-0".to_owned(), 1, None, line("a")),
            ("0-0".to_owned(), 1, Some(1), line("b")),
            ("0-1".to_owned(), 2, None, None),
            ("0-2".to_owned(), 3, None, line("a")),
            ("0-2".to_owned(), 3, Some(1), line("b")),
        ]
    );
    let end = stream.next().await.expect("an end event");
    assert_eq!(end.json(), serde_json::json!({ "reason": "limit" }));
    tail.server.stop().await;
}

#[tokio::test]
async fn tail_query_filters_table_and_op() {
    let mut tail = start("{}").await;
    for (query, problem) in [
        ("table=orders", "orders"),
        ("table=public.", "public."),
        ("op=upsert", "upsert"),
        ("limit=10001", "10001"),
        ("limit=0", "limit"),
    ] {
        let response = tail
            .get(READER, &format!("/api/v1/pipelines/plain/tail?{query}"))
            .await;
        assert_eq!(response.status(), 400, "{query}");
        let body: serde_json::Value = response.json().await.unwrap();
        assert!(
            body["detail"].as_str().unwrap().contains(problem),
            "{query}: {body}"
        );
    }
    assert_eq!(tail.state.tail.active_streams(), 0);

    let mut stream = tail
        .open("/api/v1/pipelines/plain/tail?table=public.orders&op=update")
        .await;
    tail.append(vec![
        order("orders", Op::Insert, 1, "paid"),
        order("orders", Op::Update, 1, "shipped"),
        order("items", Op::Update, 2, "paid"),
        order("orders", Op::Delete, 1, "gone"),
        order("orders", Op::Update, 3, "draft"),
    ])
    .await;
    for (id, key) in [("0-1", 1), ("0-4", 3)] {
        let event = stream.change().await;
        assert_eq!(event.id.as_deref(), Some(id));
        let change = event.json();
        assert_eq!(change["op"], "update", "{change}");
        assert_eq!(change["after"]["id"]["v"], key, "{change}");
        // The identity pipeline keeps every column.
        assert!(change["after"].get("secret").is_some(), "{change}");
    }
    tail.server.stop().await;
}

#[tokio::test]
async fn tail_limit_closes_with_end_event() {
    let mut tail = start("{}").await;
    let mut stream = tail.open("/api/v1/pipelines/plain/tail?limit=2").await;
    tail.append(vec![
        order("orders", Op::Insert, 1, "paid"),
        order("orders", Op::Insert, 2, "paid"),
        order("orders", Op::Insert, 3, "paid"),
    ])
    .await;
    assert_eq!(stream.change().await.id.as_deref(), Some("0-0"));
    assert_eq!(stream.change().await.id.as_deref(), Some("0-1"));
    let end = stream.next().await.expect("an end event");
    assert_eq!(end.event.as_deref(), Some("end"), "{end:?}");
    assert_eq!(end.json(), serde_json::json!({ "reason": "limit" }));
    assert!(stream.next().await.is_none(), "the stream ends");
    tail.wait_for_streams(0).await;
    tail.server.stop().await;
}

#[tokio::test]
async fn tail_max_duration_closes_with_end_event() {
    let tail = start("{ max_duration: 300ms }").await;
    let mut stream = tail.open("/api/v1/pipelines/plain/tail").await;
    let end = stream.next().await.expect("an end event");
    assert_eq!(end.event.as_deref(), Some("end"), "{end:?}");
    assert_eq!(end.json(), serde_json::json!({ "reason": "max_duration" }));
    assert!(stream.next().await.is_none(), "the stream ends");
    tail.server.stop().await;
}

#[tokio::test]
async fn tail_max_streams_429() {
    let tail = start("{ max_streams: 2 }").await;
    let first = tail.open("/api/v1/pipelines/plain/tail").await;
    let _second = tail.open("/api/v1/pipelines/orders/tail").await;
    let response = tail.get(READER, "/api/v1/pipelines/plain/tail").await;
    assert_eq!(response.status(), 429);
    assert_eq!(response.headers()["retry-after"], "5");
    assert_eq!(
        response.headers()["content-type"],
        "application/problem+json"
    );
    assert_eq!(tail.state.tail.active_streams(), 2);
    // A client that goes away frees its slot.
    drop(first);
    tail.wait_for_streams(1).await;
    let _third = tail.open("/api/v1/pipelines/plain/tail").await;
    assert_eq!(tail.state.tail.active_streams(), 2);
    tail.server.stop().await;
}

/// Review Focus 4 through the route: a stream whose client stops reading gets `lagged` with the
/// number skipped, while another stream on the same hub keeps getting every change.
#[tokio::test]
async fn slow_stream_gets_lagged_while_another_gets_everything() {
    const CHANGES: i64 = 100;
    let mut tail = start("{ buffer: 4 }").await;
    let mut stalled = tail.open_unpolled("/api/v1/pipelines/plain/tail").await;
    let mut reading = tail.open("/api/v1/pipelines/plain/tail").await;
    // One at a time, each read by `reading` before the next: it never falls behind, while
    // `stalled` (its 16-event queue full, then the 4-entry broadcast) does.
    for id in 0..CHANGES {
        tail.append(vec![order("orders", Op::Insert, id, "paid")])
            .await;
        let event = reading.change().await;
        assert_eq!(event.id, Some(format!("0-{id}")));
        assert_eq!(event.json()["after"]["id"]["v"], id);
    }
    // `stalled` shows changes in order, with gaps each announced by `lagged`: every change is
    // either shown or counted as dropped. (Usually one gap, once its queue is full; more if
    // the scheduler ran it late, so the count of gaps is not asserted.)
    let (mut shown, mut dropped, mut after_last_gap) = (Vec::new(), 0, 0);
    while shown.len() as u64 + dropped < CHANGES as u64 {
        let event = stalled.next().await.expect("the stalled stream is open");
        match event.event.as_deref() {
            Some("change") => {
                shown.push(event.json()["after"]["id"]["v"].as_i64().unwrap());
                after_last_gap += 1;
            }
            Some("lagged") => {
                let n = event.json()["dropped"].as_u64().unwrap();
                assert!(n > 0, "{event:?}");
                dropped += n;
                after_last_gap = 0;
            }
            other => panic!("unexpected {other:?}: {event:?}"),
        }
    }
    assert!(dropped > 0, "the stalled stream lagged");
    assert!(shown.windows(2).all(|w| w[0] < w[1]), "in order: {shown:?}");
    assert_eq!(shown.last(), Some(&(CHANGES - 1)), "{shown:?}");
    // After the last gap, at most the broadcast's 4 entries were left.
    assert!(
        after_last_gap <= 4,
        "{after_last_gap} after the gap: {shown:?}"
    );
    tail.server.stop().await;
}

#[tokio::test]
async fn tail_skips_other_sources() {
    let mut tail = start("{}").await;
    let mut stream = tail.open("/api/v1/pipelines/plain/tail").await;
    tail.append(vec![from_other(1), order("orders", Op::Insert, 2, "paid")])
        .await;
    let event = stream.change().await;
    assert_eq!(event.id.as_deref(), Some("0-1"));
    let change = event.json();
    assert_eq!(change["source_id"], "main", "{change}");
    assert_eq!(change["after"]["id"]["v"], 2, "{change}");
    tail.server.stop().await;
}

/// `ApiServer::stop` does not wait for open streams: they end with `reason: shutdown`.
#[tokio::test]
async fn tail_ends_at_shutdown() {
    let tail = start("{}").await;
    let mut stream = tail.open("/api/v1/pipelines/plain/tail").await;
    tokio::time::timeout(WAIT, tail.server.stop())
        .await
        .expect("the server stops with a stream open");
    let end = stream.next().await.expect("an end event");
    assert_eq!(end.event.as_deref(), Some("end"), "{end:?}");
    assert_eq!(end.json(), serde_json::json!({ "reason": "shutdown" }));
    assert!(stream.next().await.is_none(), "the stream ends");
}

/// On the router itself, so the paused clock can run 15 s ahead.
#[tokio::test(start_paused = true)]
async fn tail_keepalive_comment() {
    // Auth `none`: the caller is an admin with `data:read`.
    let state = ApiState::for_tests_with(catalog(), Stores::memory());
    let router = walle_api::trace::layers(
        walle_api::openapi::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    );
    let mut request = Request::builder()
        .uri("/api/v1/pipelines/plain/tail")
        .header("host", "127.0.0.1")
        .body(Body::empty())
        .unwrap();
    let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
    request.extensions_mut().insert(ConnectInfo(peer));
    let response = router.oneshot(request).await.unwrap();
    assert_eq!(response.status(), 200);
    let started = tokio::time::Instant::now();
    let mut body = response.into_body().into_data_stream();
    let frame = body.next().await.unwrap().unwrap();
    let waited = started.elapsed();
    assert!(
        (Duration::from_secs(15)..Duration::from_secs(16)).contains(&waited),
        "{waited:?}"
    );
    assert!(frame.starts_with(b":"), "a comment line: {frame:?}");
    let frame = body.next().await.unwrap().unwrap();
    assert!(frame.starts_with(b":"), "{frame:?}");
    assert!(started.elapsed() >= Duration::from_secs(30));
}
