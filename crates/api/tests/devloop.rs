//! `POST /api/v1/pipelines/{pipeline}/dry-run` and `GET /api/v1/pipelines/{pipeline}/samples`
//! (plan 16d) over a memory log, a `MemoryEnricher` and a `FakePython`: what they answer, who may
//! call them, what the audit log keeps, one run at a time, the stuck-call cap, the empty log, and
//! that the raw value of a masked column and the pipeline's own metrics are never touched.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use argon2::PasswordHasher as _;
use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use tower::ServiceExt as _;
use walle_api::catalog::{
    Catalog, PipelineDescription, PipelineEntry, SourceDescription, SourceEntry,
};
use walle_api::config::ApiConfig;
use walle_api::devloop::DevLoop;
use walle_api::state::{ApiState, InstanceInfo, Stores};
use walle_core::audit::{AuditEvent, AuditFilter, AuditStore as _};
use walle_core::log::{LogStore as _, WriterLease};
use walle_core::schema::{Column, NewSchema, Registered, SchemaError, SchemaRegistry, TableSchema};
use walle_core::{Change, Op, Origin, Position, Row, SourceId, Value};
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_testkit::{
    FakePython, MemoryAudit, MemoryEnricher, MemoryLog, MemorySchemaRegistry, python_out,
};
use walle_transform::{ColumnRule, EnrichConfig, MaskSpec, Transform, TransformConfig};
use walle_worker::chain::Chain;

/// Viewer without `data:read`.
const VIEWER: &str = "viewer";
/// Viewer with `data:read`.
const READER: &str = "reader";
/// Operator without `data:read`.
const OPERATOR: &str = "operator";
/// Operator with `data:read`.
const DEV: &str = "dev";

const PIPELINE: &str = "orders";
const DRY_RUN: &str = "/api/v1/pipelines/orders/dry-run";
const SAMPLES: &str = "/api/v1/pipelines/orders/samples";
/// The phone number every order carries before the mask.
const PHONE: &str = "5550001234";
/// Why `broken`'s functions did not load.
const BROKEN: &str = "pipelines[2].functions[0] (f): cannot import";

struct App {
    router: Router,
    enricher: Arc<MemoryEnricher>,
    log: Arc<MemoryLog>,
    audit: Arc<MemoryAudit>,
    capture: MetricsCapture,
    tokens: BTreeMap<&'static str, String>,
    lsn: u64,
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    bytes: Vec<u8>,
}

impl Reply {
    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.bytes).unwrap_or(serde_json::Value::Null)
    }

    fn text(&self) -> String {
        String::from_utf8(self.bytes.clone()).unwrap()
    }
}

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

fn pipeline(id: &str, transform: Arc<Transform>) -> PipelineEntry {
    PipelineEntry {
        description: PipelineDescription {
            id: id.into(),
            source: "main".into(),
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
        transform,
    }
}

/// `public.orders`: order 2 filtered, the phone masked to its last 4 characters, the customer
/// enriched.
fn transform() -> Arc<Transform> {
    let config = TransformConfig {
        filter: Some("after.id != 2".into()),
        columns: vec![ColumnRule {
            tables: vec!["public.orders".into()],
            mask: [(
                "phone".to_owned(),
                MaskSpec {
                    keep_first: 0,
                    keep_last: 4,
                },
            )]
            .into(),
            ..ColumnRule::default()
        }],
        enrich: vec![EnrichConfig {
            name: "customer".into(),
            tables: vec!["public.orders".into()],
            query: "SELECT id, name FROM customers WHERE id = ANY($1::int8[])".into(),
            key: "id".into(),
            join_on: "after.customer_id".into(),
            required: false,
            dsn: None,
            timeout: EnrichConfig::default_timeout(),
            max_connections: EnrichConfig::default_max_connections(),
        }],
        ..TransformConfig::default()
    };
    Arc::new(Transform::compile(&config, &[]).unwrap())
}

/// Customer 1 is `Acme`.
fn enricher() -> Arc<MemoryEnricher> {
    let enricher = Arc::new(MemoryEnricher::new());
    enricher.insert(
        "customer",
        "1",
        serde_json::json!({"id": 1, "name": "Acme"}),
    );
    enricher
}

/// A function that passes each change through.
fn passing() -> Arc<FakePython> {
    Arc::new(
        FakePython::new().function("tag", Duration::from_secs(5), |c| {
            Ok(vec![python_out(c.clone())])
        }),
    )
}

/// A gate a fake call blocks on until the test opens it, and whether a call reached it.
#[derive(Default)]
struct Gate {
    entered: AtomicBool,
    open: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn wait(&self) {
        self.entered.store(true, Ordering::SeqCst);
        let mut open = self.open.lock().unwrap();
        while !*open {
            open = self.changed.wait(open).unwrap();
        }
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.changed.notify_all();
    }

    async fn entered(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.entered.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "no call reached the gate");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// A function that blocks on `gate`, timing out after `timeout`.
fn gated(gate: &Arc<Gate>, timeout: Duration) -> Arc<FakePython> {
    let gate = Arc::clone(gate);
    Arc::new(FakePython::new().function("slow", timeout, move |c| {
        gate.wait();
        Ok(vec![python_out(c.clone())])
    }))
}

/// The registry down for schema version 9: the change keeps no schema (a version the registry
/// does not know gets positional names, as in the worker).
struct Flaky(MemorySchemaRegistry);

#[async_trait::async_trait]
impl SchemaRegistry for Flaky {
    async fn register(&self, schema: NewSchema) -> Result<Registered, SchemaError> {
        self.0.register(schema).await
    }
    async fn get(
        &self,
        source: &SourceId,
        namespace: &str,
        table: &str,
        version: u32,
    ) -> Result<Option<Arc<TableSchema>>, SchemaError> {
        if version == 9 {
            return Err(SchemaError::Backend("registry down".into()));
        }
        self.0.get(source, namespace, table, version).await
    }
    async fn history(&self, source: &SourceId) -> Result<Vec<TableSchema>, SchemaError> {
        self.0.history(source).await
    }
    async fn forget(
        &self,
        source: &SourceId,
        namespace: &str,
        table: &str,
    ) -> Result<u64, SchemaError> {
        self.0.forget(source, namespace, table).await
    }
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

/// The API with pipeline `orders` (in the dev loop, with `python` and a stuck-call cap of
/// `max_stuck`), `plain` (not in it) and `broken` (whose functions failed to load: P15), over a one-partition log of source `main` where
/// `public.orders (id, customer_id, phone)` is version 1 and the registry fails version 9.
async fn app(python: Arc<FakePython>, max_stuck: usize) -> App {
    app_with(python, max_stuck, walle_api::devloop::DEADLINE).await
}

/// [`app`] with the dev loop's request `deadline`.
async fn app_with(python: Arc<FakePython>, max_stuck: usize, deadline: Duration) -> App {
    let log = Arc::new(MemoryLog::new(1));
    let schemas = MemorySchemaRegistry::new();
    schemas
        .register(NewSchema {
            source_id: SourceId::from("main"),
            namespace: "public".into(),
            table: "orders".into(),
            columns: vec![
                column("id", "int8", Some(1)),
                column("customer_id", "int8", None),
                column("phone", "text", None),
            ],
            first_position: Position::postgres(1, 0),
        })
        .await
        .unwrap();
    let audit = Arc::new(MemoryAudit::new());
    let mut tokens = BTreeMap::new();
    let mut entries = Vec::new();
    for (id, role, permissions) in [
        (VIEWER, "viewer", "[]"),
        (READER, "viewer", "[\"data:read\"]"),
        (OPERATOR, "operator", "[]"),
        (DEV, "operator", "[\"data:read\"]"),
    ] {
        let (token, hash) = token(id);
        entries.push(format!(
            "{{ id: {id}, hash: \"{hash}\", role: {role}, permissions: {permissions} }}"
        ));
        tokens.insert(id, token);
    }
    let yaml = format!(
        "listen: \"127.0.0.1:0\"\nauth: {{ methods: [tokens], tokens: [{}] }}",
        entries.join(", ")
    );
    let config: ApiConfig = serde_saphyr::from_str(&yaml).unwrap();
    config.validate().unwrap();
    let transform = transform();
    let catalog = Catalog::new(
        vec![SourceEntry {
            description: SourceDescription {
                id: "main".into(),
                connection: "postgres://db/app".into(),
                publication: "walle".into(),
                slot: "walle".into(),
                initial_snapshot: false,
                published_tables: None,
                namespace: None,
            },
        }],
        vec![
            pipeline(PIPELINE, Arc::clone(&transform)),
            pipeline("plain", Arc::new(Transform::identity())),
            pipeline("broken", Arc::new(Transform::identity())),
        ],
        b"{}",
    );
    let capture = MetricsCapture::new();
    let mut state = ApiState::new(
        &config,
        catalog,
        InstanceInfo::new("test", vec!["api".into()]),
        capture.meter(),
        Stores {
            audit: audit.clone(),
            logs: Stores::log_of("main", log.clone()),
            retention: log.clone(),
            schemas: Arc::new(Flaky(schemas)),
            ..Stores::memory()
        },
    )
    .unwrap();
    let enricher = enricher();
    let chain = Chain::new(
        PIPELINE,
        transform,
        Some(Arc::clone(&enricher) as _),
        Some(python as _),
        &[],
        max_stuck,
        &capture.meter(),
    );
    state.devloop.insert(
        PIPELINE.into(),
        Arc::new(DevLoop::new(chain).with_deadline(deadline)),
    );
    state
        .devloop_unavailable
        .insert("broken".into(), BROKEN.into());
    let router = walle_api::trace::layers(
        walle_api::openapi::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    );
    App {
        router,
        enricher,
        log,
        audit,
        capture,
        tokens,
        lsn: 10,
    }
}

impl App {
    /// Appends an insert of order `id` of `customer`, with schema `version`.
    async fn append(&mut self, id: i64, customer: i64, version: u32) {
        self.append_row(id, Value::Int(customer), version).await;
    }

    /// Appends an insert of order `id` whose `customer_id` is `customer`, with schema `version`.
    async fn append_row(&mut self, id: i64, customer: Value, version: u32) {
        self.append_op(Op::Insert, id, customer, version).await;
    }

    /// Appends a change of `op` on order `id`; a truncate or a message has no row.
    async fn append_op(&mut self, op: Op, id: i64, customer: Value, version: u32) {
        let row = !matches!(op, Op::Truncate | Op::Message);
        self.lsn += 1;
        let change = Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from("main"),
            namespace: "public".into(),
            table: "orders".into(),
            op,
            key: Row(vec![Value::Int(id)]),
            before: None,
            after: row.then(|| Row(vec![Value::Int(id), customer, Value::Text(PHONE.into())])),
            changed_cols: None,
            schema_version: version,
            position: Position::postgres(self.lsn, 0),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema: None,
            trace: None,
            route: None,
        };
        let lease = WriterLease {
            writer: "test".into(),
            epoch: 1,
        };
        self.log.append(&lease, 0, vec![change]).await.unwrap();
    }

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
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 24)
            .await
            .unwrap()
            .to_vec();
        Reply {
            status,
            headers,
            bytes,
        }
    }

    async fn dry_run(&self, who: &str, body: &str) -> Reply {
        self.call(who, Method::POST, DRY_RUN, Some(body)).await
    }

    async fn samples(&self, who: &str, query: &str) -> Reply {
        self.call(who, Method::GET, &format!("{SAMPLES}?{query}"), None)
            .await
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
}

fn runs(snapshot: &Snapshot, kind: &str, outcome: &str) -> Option<f64> {
    snapshot.counter(
        "walle.devloop.runs",
        &[("pipeline", PIPELINE), ("kind", kind), ("outcome", outcome)],
    )
}

/// Orders 1 (customer 1), 2 (filtered) and 3 (schema version 9, which the registry fails), newest
/// first: each sample's change as step 5 receives it (masked, enriched) and its outcome.
#[tokio::test]
async fn dry_run_returns_staged_and_outcomes() {
    let mut app = app(passing(), 1).await;
    app.append(1, 1, 1).await;
    app.append(2, 1, 1).await;
    app.append(3, 1, 9).await;

    let reply = app.dry_run(DEV, r#"{"wait_ms": 0}"#).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    let body = reply.json();
    assert_eq!(body["from_log"], 3);
    assert_eq!(body["waited"], 0);
    assert_eq!(body["scanned"], 3);
    assert_eq!(body["hint"], serde_json::Value::Null);
    let samples = body["samples"].as_array().unwrap();
    let offsets: Vec<u64> = samples
        .iter()
        .map(|s| s["offset"].as_u64().unwrap())
        .collect();
    assert_eq!(offsets, [2, 1, 0], "newest first");
    assert!(samples.iter().all(|s| s["partition"] == 0));

    let failed = &samples[0];
    assert_eq!(failed["outcome"]["kind"], "failed");
    assert_eq!(failed["outcome"]["stage"], "schema");
    assert_eq!(failed["staged"], serde_json::json!([]));

    let filtered = &samples[1];
    assert_eq!(
        filtered["outcome"],
        serde_json::json!({"kind": "filtered", "reason": "filter"})
    );
    assert_eq!(filtered["staged"], serde_json::json!([]));

    let delivered = &samples[2];
    let staged = delivered["staged"].as_array().unwrap();
    assert_eq!(staged.len(), 1);
    assert_eq!(staged[0]["after"]["id"]["v"], 1);
    assert_eq!(staged[0]["after"]["phone"]["v"], "****1234", "masked");
    assert_eq!(staged[0]["enriched"]["customer"]["name"], "Acme");
    assert_eq!(delivered["outcome"]["kind"], "delivered");
    let outputs = delivered["outcome"]["outputs"].as_array().unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0]["change"], staged[0]);
    assert_eq!(outputs[0]["route"], serde_json::Value::Null);

    // Bad parameters, and a pipeline without a dev loop.
    for body in [
        r#"{"limit": 0}"#,
        r#"{"limit": 201}"#,
        r#"{"wait_ms": 20001}"#,
        r#"{"table": "orders"}"#,
        r#"{"op": "upsert"}"#,
    ] {
        let reply = app.dry_run(DEV, body).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{body}");
    }
    let reply = app
        .call(
            DEV,
            Method::POST,
            "/api/v1/pipelines/plain/dry-run",
            Some("{}"),
        )
        .await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND);
    let reply = app
        .call(DEV, Method::GET, "/api/v1/pipelines/plain/samples", None)
        .await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND);
}

/// The dry run needs operator and `data:read`; the export needs viewer and `data:read`.
#[tokio::test]
async fn dry_run_needs_operator_and_data_read() {
    let mut app = app(passing(), 1).await;
    app.append(1, 1, 1).await;
    for who in [VIEWER, READER, OPERATOR] {
        let reply = app.dry_run(who, r#"{"wait_ms": 0}"#).await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN, "{who}");
    }
    assert_eq!(
        app.dry_run(DEV, r#"{"wait_ms": 0}"#).await.status,
        StatusCode::OK
    );
    for who in [VIEWER, OPERATOR] {
        let reply = app.samples(who, "wait_ms=0").await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN, "{who}");
    }
    for who in [READER, DEV] {
        let reply = app.samples(who, "wait_ms=0").await;
        assert_eq!(reply.status, StatusCode::OK, "{who}");
    }
}

/// Both are audited with their parameters, and no row value, denied or not.
#[tokio::test]
async fn dry_run_is_audited_without_payloads() {
    let mut app = app(passing(), 1).await;
    app.append(1, 1, 1).await;
    let reply = app
        .dry_run(
            DEV,
            r#"{"limit": 5, "table": "public.orders", "op": "insert", "wait_ms": 0}"#,
        )
        .await;
    assert_eq!(reply.status, StatusCode::OK);
    let reply = app.samples(READER, "limit=7&wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::OK);
    let reply = app.dry_run(OPERATOR, r#"{"wait_ms": 0}"#).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    let reply = app.samples(VIEWER, "limit=3&op=insert&wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);

    let rows = app.audit_rows().await;
    let row = |action: &str, actor: &str| {
        rows.iter()
            .find(|r| r.action == action && r.actor == actor)
            .unwrap_or_else(|| panic!("no {action} row of {actor}: {rows:?}"))
            .clone()
    };
    let dry_run = row("dry_run_pipeline", "token:dev");
    assert_eq!(dry_run.resource, "pipeline:orders");
    assert_eq!(
        dry_run.params,
        serde_json::json!({"limit": 5, "table": "public.orders", "op": "insert", "wait_ms": 0})
    );
    assert_eq!(dry_run.status, Some(200));
    let export = row("export_samples", "token:reader");
    assert_eq!(export.resource, "pipeline:orders");
    assert_eq!(
        export.params,
        serde_json::json!({"limit": 7, "table": null, "op": null, "wait_ms": 0})
    );
    let denied = row("dry_run_pipeline", "token:operator");
    assert_eq!(denied.status, Some(403));
    let denied_export = row("export_samples", "token:viewer");
    assert_eq!(denied_export.status, Some(403));
    assert_eq!(denied_export.resource, "pipeline:orders");
    assert_eq!(
        denied_export.params,
        serde_json::json!({"limit": 3, "table": null, "op": "insert", "wait_ms": 0})
    );
    for row in [dry_run, export, denied, denied_export] {
        let params = row.params.to_string();
        for value in [PHONE, "1234", "Acme"] {
            assert!(!params.contains(value), "{value} in {params}");
        }
    }
}

/// While a dry run runs, another dry run and an export of the pipeline answer 409.
#[tokio::test]
async fn dry_run_conflict_409() {
    let gate = Arc::new(Gate::default());
    let mut app = app(gated(&gate, Duration::from_secs(10)), 1).await;
    app.append(1, 1, 1).await;
    let app = Arc::new(app);

    let first = tokio::spawn({
        let app = Arc::clone(&app);
        async move { app.dry_run(DEV, r#"{"wait_ms": 0}"#).await }
    });
    gate.entered().await;
    let reply = app.dry_run(DEV, r#"{"wait_ms": 0}"#).await;
    assert_eq!(reply.status, StatusCode::CONFLICT, "{}", reply.text());
    let reply = app.samples(DEV, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::CONFLICT, "{}", reply.text());

    gate.open();
    let reply = first.await.unwrap();
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.json()["samples"][0]["outcome"]["kind"], "delivered");
    // Free again.
    assert_eq!(app.samples(DEV, "wait_ms=0").await.status, StatusCode::OK);

    let snapshot = app.capture.collect().await;
    assert_eq!(runs(&snapshot, "dry_run", "busy"), Some(1.0));
    assert_eq!(runs(&snapshot, "export", "busy"), Some(1.0));
    assert_eq!(runs(&snapshot, "dry_run", "ok"), Some(1.0));
    assert_eq!(runs(&snapshot, "export", "ok"), Some(1.0));
}

/// A Python call stuck past its timeout reports `would_retry`; at the chain's stuck-call cap the
/// dry run answers 503 until it returns, and the export, which calls no Python, still runs.
#[tokio::test]
async fn dry_run_busy_stuck_503() {
    let gate = Arc::new(Gate::default());
    let mut app = app(gated(&gate, Duration::from_millis(50)), 1).await;
    app.append(1, 1, 1).await;

    let reply = app.dry_run(DEV, r#"{"wait_ms": 0}"#).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    let outcome = &reply.json()["samples"][0]["outcome"];
    assert_eq!(outcome["kind"], "would_retry");
    assert!(
        outcome["reason"].as_str().unwrap().contains("timed out"),
        "{outcome}"
    );

    let reply = app.dry_run(DEV, r#"{"wait_ms": 0}"#).await;
    assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(reply.json()["detail"], "dry runs are busy (stuck calls)");
    // An export calls no Python, so the cap does not stop it.
    let reply = app.samples(DEV, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    assert_eq!(reply.text().lines().count(), 1);
    let snapshot = app.capture.collect().await;
    assert_eq!(runs(&snapshot, "dry_run", "busy"), Some(1.0));
    assert_eq!(runs(&snapshot, "export", "ok"), Some(1.0));

    gate.open();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let reply = app.dry_run(DEV, r#"{"wait_ms": 0}"#).await;
        if reply.status == StatusCode::OK {
            break;
        }
        assert!(Instant::now() < deadline, "still at the cap");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// An empty log answers within `wait_ms` with no samples and the hint.
#[tokio::test]
async fn dry_run_empty_log_hint() {
    let app = app(passing(), 1).await;
    let started = Instant::now();
    let reply = app.dry_run(DEV, r#"{"wait_ms": 300}"#).await;
    let took = started.elapsed();
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    let body = reply.json();
    assert_eq!(body["samples"], serde_json::json!([]));
    assert_eq!(body["from_log"], 0);
    assert_eq!(body["waited"], 0);
    assert!(
        body["hint"]
            .as_str()
            .unwrap()
            .contains("log.retention.keep"),
        "{body}"
    );
    assert!(took >= Duration::from_millis(300), "waited {took:?}");
    assert!(took < Duration::from_secs(5), "took {took:?}");

    // An empty export says why in `walle-hint` (P16).
    let reply = app.samples(DEV, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::OK);
    assert!(reply.bytes.is_empty());
    let hint = reply.headers["walle-hint"].to_str().unwrap();
    assert!(hint.contains("log.retention.keep"), "{hint}");
}

/// An export whose samples were all filtered before step 5 is empty too, and its hint says so.
#[tokio::test]
async fn empty_export_hint_when_all_filtered() {
    let mut app = app(passing(), 1).await;
    app.append(2, 1, 1).await;
    let reply = app.samples(READER, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    assert!(reply.bytes.is_empty());
    assert_eq!(
        reply.headers["walle-hint"],
        "the one change sampled was filtered before the Python functions, or skipped"
    );
    app.append(1, 1, 1).await;
    let reply = app.samples(READER, "wait_ms=0").await;
    assert_eq!(reply.text().lines().count(), 1);
    assert!(!reply.headers.contains_key("walle-hint"), "not empty");
}

/// A log with truncates and messages only has entries but no row changes: the export's hint says
/// so, not that the log holds none of the pipeline's changes.
#[tokio::test]
async fn empty_export_hint_when_no_row_changes() {
    let mut app = app(passing(), 1).await;
    app.append_op(Op::Truncate, 1, Value::Null, 1).await;
    app.append_op(Op::Message, 2, Value::Null, 1).await;
    let reply = app.samples(READER, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    assert!(reply.bytes.is_empty());
    assert_eq!(
        reply.headers["walle-hint"],
        "the log holds no row changes (insert, update, delete, read) for this pipeline"
    );
}

/// Ruling P15: a pipeline whose functions failed to load in this API-only process has no dev
/// loop: its dry run and export answer 503 with the reason (counted as errors); the other
/// pipelines' work.
#[tokio::test]
async fn functions_failed_to_load_503() {
    let mut app = app(passing(), 1).await;
    app.append(1, 1, 1).await;
    for (method, path, body) in [
        (Method::POST, "/api/v1/pipelines/broken/dry-run", Some("{}")),
        (Method::GET, "/api/v1/pipelines/broken/samples", None),
    ] {
        let reply = app.call(DEV, method, path, body).await;
        assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(
            reply.json()["detail"],
            format!("dry runs are unavailable: functions failed to load: {BROKEN}"),
            "{path}"
        );
    }
    let reply = app.dry_run(DEV, r#"{"wait_ms": 0}"#).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    assert_eq!(reply.json()["samples"][0]["outcome"]["kind"], "delivered");
    let snapshot = app.capture.collect().await;
    let broken = |kind| {
        snapshot.counter(
            "walle.devloop.runs",
            &[("pipeline", "broken"), ("kind", kind), ("outcome", "error")],
        )
    };
    assert_eq!(
        (broken("dry_run"), broken("export")),
        (Some(1.0), Some(1.0))
    );
}

/// The export is JSON Lines, oldest first, of each change as step 5 receives it; a filtered one
/// is left out.
#[tokio::test]
async fn samples_jsonl_loads_in_order() {
    let mut app = app(passing(), 1).await;
    for id in [1, 2, 4, 5] {
        app.append(id, 1, 1).await;
    }
    let reply = app.samples(READER, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    assert_eq!(reply.headers["content-type"], "application/jsonl");
    assert_eq!(
        reply.headers["walle-skipped"], "0",
        "order 2 is filtered, not skipped"
    );
    assert!(!reply.headers.contains_key("walle-skipped-reason"));
    let text = reply.text();
    assert!(text.ends_with('\n'));
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let ids: Vec<i64> = lines
        .iter()
        .map(|c| c["after"]["id"]["v"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [1, 4, 5], "oldest first, without the filtered one");
    for change in &lines {
        assert_eq!(change["table"], "orders");
        assert_eq!(change["namespace"], "public");
        assert_eq!(change["op"], "insert");
        assert_eq!(change["after"]["phone"]["v"], "****1234");
        assert_eq!(change["enriched"]["customer"]["name"], "Acme");
    }

    let reply = app.samples(READER, "limit=2&wait_ms=0").await;
    assert_eq!(reply.text().lines().count(), 2, "the newest 2");

    for query in [
        "limit=0",
        "limit=201",
        "wait_ms=20001",
        "op=upsert",
        "table=orders",
    ] {
        let reply = app.samples(READER, query).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{query}");
    }
}

/// An export holds row changes only (P14): a truncate or a message in the log is not a Python
/// input, so it is left out and not counted as skipped; asking for those ops is a 400. A dry run
/// still takes them.
#[tokio::test]
async fn export_holds_row_changes_only() {
    let mut app = app(passing(), 1).await;
    app.append(1, 1, 1).await;
    app.append_op(Op::Truncate, 2, Value::Null, 1).await;
    app.append_op(Op::Message, 3, Value::Null, 1).await;
    app.append(4, 1, 1).await;

    let reply = app.samples(READER, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    assert_eq!(reply.headers["walle-skipped"], "0");
    let ops: Vec<String> = reply
        .text()
        .lines()
        .map(|line| {
            let change: serde_json::Value = serde_json::from_str(line).unwrap();
            change["op"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(ops, ["insert", "insert"]);
    // `limit` counts row changes: the truncate and the message are passed over (M4).
    let reply = app.samples(READER, "limit=2&wait_ms=0").await;
    assert_eq!(reply.text().lines().count(), 2, "{}", reply.text());

    for op in ["truncate", "message"] {
        let reply = app.samples(READER, &format!("op={op}&wait_ms=0")).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{op}");
        assert!(
            reply.text().contains("row changes only"),
            "{}",
            reply.text()
        );
    }
    let reply = app.samples(READER, "op=read&wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::OK);

    let reply = app
        .dry_run(DEV, r#"{"op": "truncate", "wait_ms": 0}"#)
        .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    // Every 400 counts as an error, the op refusal included (M7).
    let reply = app.samples(READER, "limit=0").await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    let reply = app.dry_run(DEV, r#"{"limit": 0}"#).await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    let snapshot = app.capture.collect().await;
    assert_eq!(
        runs(&snapshot, "export", "error"),
        Some(3.0),
        "2 ops, 1 limit"
    );
    assert_eq!(runs(&snapshot, "dry_run", "error"), Some(1.0));
}

/// With the enrichment source down, the export answers 200 with only the changes it could stage
/// and says how many it left out, and why (P8).
#[tokio::test]
async fn samples_report_skipped_changes() {
    let mut app = app(passing(), 1).await;
    app.append(1, 1, 1).await;
    app.append_row(3, Value::Null, 1).await;
    app.append(4, 1, 1).await;
    app.enricher.fail_next(walle_core::EnrichError {
        kind: walle_core::EnrichErrorKind::Connect,
        message: "connection refused".into(),
    });

    let reply = app.samples(READER, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    assert_eq!(reply.headers["walle-skipped"], "2");
    // The stage form only, never the message text (M8).
    assert_eq!(reply.headers["walle-skipped-reason"], "would_retry");
    assert!(!reply.headers.contains_key("walle-hint"));
    let ids: Vec<i64> = reply
        .text()
        .lines()
        .map(|line| {
            let change: serde_json::Value = serde_json::from_str(line).unwrap();
            change["after"]["id"]["v"].as_i64().unwrap()
        })
        .collect();
    assert_eq!(ids, [3], "only the change that needed no lookup");
}

/// Both count against the caller's mutation rate limit (burst 10).
#[tokio::test]
async fn samples_are_rate_limited() {
    let app = app(passing(), 1).await;
    for n in 0..10 {
        let reply = app.samples(READER, "wait_ms=0").await;
        assert_eq!(reply.status, StatusCode::OK, "request {n}");
    }
    let reply = app.samples(READER, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(reply.headers.contains_key("retry-after"));
    let reply = app.dry_run(READER, r#"{"wait_ms": 0}"#).await;
    assert_eq!(
        reply.status,
        StatusCode::TOO_MANY_REQUESTS,
        "a denied call spends the same budget"
    );
}

/// The raw value of the masked column is in neither answer.
#[tokio::test]
async fn samples_never_contain_raw_masked_value() {
    let mut app = app(passing(), 1).await;
    for id in [1, 3] {
        app.append(id, 1, 1).await;
    }
    let dry_run = app.dry_run(DEV, r#"{"wait_ms": 0}"#).await;
    assert_eq!(dry_run.status, StatusCode::OK);
    let export = app.samples(DEV, "wait_ms=0").await;
    assert_eq!(export.status, StatusCode::OK);
    for reply in [dry_run, export] {
        assert!(reply.text().contains("****1234"));
        assert!(
            !reply
                .bytes
                .windows(PHONE.len())
                .any(|w| w == PHONE.as_bytes()),
            "{}",
            reply.text()
        );
    }
}

/// A dry run and an export record `walle.devloop.runs` and none of the pipeline's transform,
/// enrichment, Python or delivery instruments.
#[tokio::test]
async fn dry_run_records_no_pipeline_metrics() {
    let mut app = app(passing(), 1).await;
    app.append(1, 1, 1).await;
    app.append(2, 1, 1).await;
    app.append(3, 1, 9).await;
    assert_eq!(
        app.dry_run(DEV, r#"{"wait_ms": 0}"#).await.status,
        StatusCode::OK
    );
    assert_eq!(app.samples(DEV, "wait_ms=0").await.status, StatusCode::OK);

    let snapshot = app.capture.collect().await;
    assert_eq!(runs(&snapshot, "dry_run", "ok"), Some(1.0));
    assert_eq!(runs(&snapshot, "export", "ok"), Some(1.0));
    let p = [("pipeline", PIPELINE)];
    for counter in [
        "walle.transform.errors",
        "walle.transform.outputs",
        "walle.filtered",
        "walle.enrich.keys",
        "walle.enrich.rows",
        "walle.enrich.errors",
        "walle.python.timeouts",
        "walle.deliveries",
        "walle.retries",
        "walle.parked",
    ] {
        assert_eq!(snapshot.counter(counter, &p), None, "{counter}");
    }
    for histogram in [
        "walle.transform.duration",
        "walle.enrich.duration",
        "walle.delivery.duration",
    ] {
        assert_eq!(snapshot.histogram_count(histogram, &p), None, "{histogram}");
    }
    assert_eq!(snapshot.gauge("walle.python.stuck_calls", &p), None);
}

/// A chain still running at the deadline (25 s; 300 ms here) answers 503, not 500, and keeps the
/// pipeline busy until it ends.
#[tokio::test]
async fn dry_run_past_deadline_503() {
    let gate = Arc::new(Gate::default());
    let mut app = app_with(
        gated(&gate, Duration::from_secs(60)),
        1,
        Duration::from_millis(300),
    )
    .await;
    app.append(1, 1, 1).await;

    let started = Instant::now();
    let reply = app.dry_run(DEV, r#"{"wait_ms": 0}"#).await;
    assert_eq!(
        reply.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        reply.text()
    );
    assert!(
        reply.json()["detail"]
            .as_str()
            .unwrap()
            .contains("did not finish within 0.3 s"),
        "{}",
        reply.text()
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    let reply = app.samples(DEV, "wait_ms=0").await;
    assert_eq!(reply.status, StatusCode::CONFLICT, "still running");

    gate.open();
    let snapshot = app.capture.collect().await;
    assert_eq!(runs(&snapshot, "dry_run", "error"), Some(1.0));
    assert_eq!(runs(&snapshot, "export", "busy"), Some(1.0));
}
