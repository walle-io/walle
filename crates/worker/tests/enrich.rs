//! SQL enrichment in the worker (`at_least_once` and `at_most_once`), with an in-memory enricher:
//! one lookup per enrichment per batch, after the filter; `required`; lookup failures as
//! retryable delivery failures of only the changes that needed them; deletes; `enriched` in CEL;
//! and no cost for a pipeline without `enrich`. One partition; the lsn of a change equals its
//! offset.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio_util::sync::CancellationToken;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::parking::{ErrorKind, Parked, ParkedFilter, ParkedStatus, ParkingStore, Tombstone};
use walle_core::payload::ChangeV1;
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_core::sink::{DeliveryGuarantee, SinkError};
use walle_core::{
    Change, EnrichError, EnrichErrorKind, Op, Position, RouteField, RouteKind, RouteValue, Row,
    SourceId, Value,
};
use walle_telemetry::WorkerMetrics;
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_testkit::{
    MemoryEnricher, MemoryLog, MemoryParking, MemorySchemaRegistry, MemoryTxnSink, RecordingSink,
};
use walle_transform::{ColumnRule, EnrichConfig, Transform, TransformConfig};
use walle_worker::{FailurePolicy, RetryPolicy, Worker, WorkerConfig, WorkerError};

const PIPELINE: &str = "p";
const P: (&str, &str) = ("pipeline", PIPELINE);
const E: (&str, &str) = ("enrichment", "customer");

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

fn id_of(c: &Change) -> i64 {
    match c.key.0[0] {
        Value::Int(k) => k,
        ref other => panic!("unexpected key {other:?}"),
    }
}

fn base(lsn: u64, table: &str, id: i64) -> Change {
    Change {
        table: table.into(),
        ..walle_testkit::change("s", lsn, id)
    }
}

/// A `public.orders` insert: `after` is `(id, customer_id)`.
fn order(lsn: u64, id: i64, customer: Option<i64>) -> Change {
    Change {
        after: Some(Row(vec![
            Value::Int(id),
            customer.map_or(Value::Null, Value::Int),
        ])),
        ..base(lsn, "orders", id)
    }
}

/// A `public.users` insert: `after` is `(id, name)`.
fn user(lsn: u64, id: i64) -> Change {
    Change {
        after: Some(Row(vec![Value::Int(id), Value::Text("u".into())])),
        ..base(lsn, "users", id)
    }
}

/// Registers `public.orders (id key, customer_id)` and `public.users (id key, name)`, each as
/// version 1, the version testkit changes carry.
async fn registry() -> Arc<MemorySchemaRegistry> {
    let registry = Arc::new(MemorySchemaRegistry::new());
    let column = |name: &str, type_name: &str, key: Option<u16>| Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable: key.is_none(),
        key_ordinal: key,
        source: serde_json::Value::Null,
    };
    for (table, second) in [
        ("orders", column("customer_id", "int8", None)),
        ("users", column("name", "text", None)),
    ] {
        let version = registry
            .register(NewSchema {
                source_id: SourceId::from("s"),
                namespace: "public".into(),
                table: table.into(),
                columns: vec![column("id", "int8", Some(1)), second],
                first_position: Position::postgres(0, 0),
            })
            .await
            .unwrap()
            .version;
        assert_eq!(version, 1);
    }
    registry
}

/// Appends `changes` to partition 0; each change's lsn must equal its offset.
async fn append(log: &dyn LogStore, changes: Vec<Change>) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let start = log.end(0).await.unwrap().0;
    for (i, c) in changes.iter().enumerate() {
        assert_eq!(lsn_of(c), start + i as u64, "lsn == offset");
    }
    log.append(&lease, 0, changes).await.unwrap();
}

/// The `customer` enrichment of `public.orders`, joined on `join_on`.
fn customer(join_on: &str, required: bool) -> EnrichConfig {
    EnrichConfig {
        name: "customer".into(),
        tables: vec!["public.orders".into()],
        query: "SELECT id, name, plan FROM customers WHERE id = ANY($1::int8[])".into(),
        key: "id".into(),
        join_on: join_on.into(),
        required,
        dsn: None,
        timeout: EnrichConfig::default_timeout(),
        max_connections: EnrichConfig::default_max_connections(),
    }
}

fn enriching(required: bool) -> TransformConfig {
    TransformConfig {
        enrich: vec![customer("after.customer_id", required)],
        ..TransformConfig::default()
    }
}

fn compile(config: TransformConfig) -> Arc<Transform> {
    Arc::new(Transform::compile(&config, &route_fields()).unwrap())
}

fn route_fields() -> [RouteField; 1] {
    [RouteField {
        name: "topic",
        kind: RouteKind::Text,
    }]
}

/// Customers 1 (Acme) and 2 (Beta); no customer 9.
fn enricher() -> Arc<MemoryEnricher> {
    let enricher = Arc::new(MemoryEnricher::new());
    enricher.insert(
        "customer",
        "1",
        serde_json::json!({"id": 1, "name": "Acme", "plan": "gold"}),
    );
    enricher.insert(
        "customer",
        "2",
        serde_json::json!({"id": 2, "name": "Beta", "plan": "free"}),
    );
    enricher
}

fn config(transform: Arc<Transform>, enricher: Option<&Arc<MemoryEnricher>>) -> WorkerConfig {
    WorkerConfig {
        failure: FailurePolicy {
            retry: RetryPolicy {
                initial: Duration::from_millis(10),
                max: Duration::from_millis(50),
                max_attempts: None,
                jitter: 0.0,
            },
            ..FailurePolicy::default()
        },
        transform,
        enricher: enricher.map(|e| Arc::clone(e) as _),
        ..WorkerConfig::new(
            PIPELINE,
            ConsumerGroup("g".into()),
            ConsumerLease {
                member: "w".into(),
                epoch: 1,
            },
            vec![0],
        )
    }
}

/// `config` whose parked changes wait for `retry_now`.
fn retry_by_hand(transform: Arc<Transform>, enricher: &Arc<MemoryEnricher>) -> WorkerConfig {
    let mut cfg = config(transform, Some(enricher));
    cfg.failure.retry.initial = Duration::from_secs(3600);
    cfg.failure.retry.max = Duration::from_secs(3600);
    cfg
}

type Handle = tokio::task::JoinHandle<Result<(), WorkerError>>;

struct Running {
    shutdown: CancellationToken,
    handle: Handle,
}

impl Running {
    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(2), self.handle)
            .await
            .expect("run returns after shutdown")
            .unwrap()
            .unwrap();
    }
}

struct Fixture {
    log: Arc<MemoryLog>,
    parking: Arc<MemoryParking>,
    registry: Arc<MemorySchemaRegistry>,
}

impl Fixture {
    async fn new(changes: Vec<Change>) -> Self {
        let log = Arc::new(MemoryLog::new(1));
        append(log.as_ref(), changes).await;
        Self {
            log,
            parking: Arc::new(MemoryParking::new()),
            registry: registry().await,
        }
    }

    fn spawn(
        &self,
        sink: &Arc<RecordingSink>,
        config: WorkerConfig,
        capture: &MetricsCapture,
    ) -> Running {
        let worker = Worker::new(
            self.log.clone(),
            self.parking.clone(),
            self.registry.clone(),
            sink.clone(),
            config,
        )
        .with_metrics(WorkerMetrics::new(&capture.meter()));
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        Running {
            shutdown,
            handle: tokio::spawn(async move { worker.run(token).await }),
        }
    }

    async fn wait_committed(&self, end: u64) {
        let log = self.log.clone();
        wait_until("all committed", async || {
            log.committed(&ConsumerGroup("g".into()), 0).await.unwrap() == Some(Offset(end))
        })
        .await;
    }

    async fn parked(&self) -> Vec<Parked> {
        self.parking
            .list(
                PIPELINE,
                ParkedFilter {
                    status: None,
                    partition: None,
                    after: None,
                    limit: 1000,
                },
            )
            .await
            .unwrap()
    }

    async fn tombstones(&self) -> Vec<Tombstone> {
        self.parking.tombstones(PIPELINE, 100).await.unwrap()
    }
}

async fn wait_until(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

/// Every change the sink acknowledged, in delivery order.
fn delivered(sink: &RecordingSink) -> Vec<Change> {
    sink.deliveries()
        .into_iter()
        .flat_map(|d| d.changes)
        .collect()
}

fn payload(c: &Change) -> serde_json::Value {
    serde_json::to_value(ChangeV1::new(c)).unwrap()
}

/// The `enriched.customer.name` of a delivered change's payload (`Null` for a null row).
fn customer_name(c: &Change) -> serde_json::Value {
    let p = payload(c);
    let row = &p["enriched"]["customer"];
    assert!(
        p["enriched"].as_object().unwrap().contains_key("customer"),
        "{p}"
    );
    if row.is_null() {
        serde_json::Value::Null
    } else {
        row["name"].clone()
    }
}

fn enrich_counter(snapshot: &Snapshot, name: &str) -> Option<f64> {
    snapshot.counter(name, &[P, E])
}

/// Orders 10..=14 of customers 1, 1, 2, null and 9.
fn five_orders() -> Vec<Change> {
    vec![
        order(0, 10, Some(1)),
        order(1, 11, Some(1)),
        order(2, 12, Some(2)),
        order(3, 13, None),
        order(4, 14, Some(9)),
    ]
}

#[tokio::test]
async fn enriches_once_per_batch() {
    let f = Fixture::new(five_orders()).await;
    let enricher = enricher();
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let running = f.spawn(
        &sink,
        config(compile(enriching(false)), Some(&enricher)),
        &capture,
    );
    f.wait_committed(5).await;
    running.stop().await;

    assert_eq!(
        enricher.calls(),
        vec![(
            "customer".to_owned(),
            vec!["1".into(), "2".into(), "9".into()]
        )]
    );
    let names: Vec<_> = delivered(&sink).iter().map(customer_name).collect();
    assert_eq!(
        names,
        vec![
            serde_json::json!("Acme"),
            serde_json::json!("Acme"),
            serde_json::json!("Beta"),
            serde_json::Value::Null,
            serde_json::Value::Null,
        ]
    );
    let snapshot = capture.collect().await;
    assert_eq!(enrich_counter(&snapshot, "walle.enrich.keys"), Some(3.0));
    assert_eq!(enrich_counter(&snapshot, "walle.enrich.rows"), Some(2.0));
    assert_eq!(
        snapshot.histogram_count("walle.enrich.duration", &[P, E]),
        Some(1)
    );
    assert!(f.parked().await.is_empty());
}

#[tokio::test]
async fn filter_runs_before_enrich() {
    let f = Fixture::new(five_orders()).await;
    let enricher = enricher();
    let sink = Arc::new(RecordingSink::new());
    let transform = compile(TransformConfig {
        filter: Some("after.id != 12".into()),
        ..enriching(false)
    });
    let running = f.spawn(
        &sink,
        config(transform, Some(&enricher)),
        &MetricsCapture::new(),
    );
    f.wait_committed(5).await;
    running.stop().await;

    assert_eq!(
        enricher.calls(),
        vec![("customer".to_owned(), vec!["1".into(), "9".into()])]
    );
    let ids: Vec<_> = delivered(&sink).iter().map(id_of).collect();
    assert_eq!(ids, vec![10, 11, 13, 14]);
}

#[tokio::test]
async fn required_missing_fails_change() {
    let f = Fixture::new(five_orders()).await;
    let enricher = enricher();
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let running = f.spawn(
        &sink,
        config(compile(enriching(true)), Some(&enricher)),
        &capture,
    );
    f.wait_committed(5).await;
    running.stop().await;

    let ids: Vec<_> = delivered(&sink).iter().map(id_of).collect();
    assert_eq!(
        ids,
        vec![10, 11, 12, 13],
        "a null join value is not required"
    );
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(4));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(parked[0].error_info.kind, ErrorKind::Transform);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("enrich: enrich customer: no row for key 9")
    );
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter(
            "walle.transform.errors",
            &[P, ("stage", "enrich"), ("action", "dead")]
        ),
        Some(1.0)
    );
}

fn query_error() -> EnrichError {
    EnrichError {
        kind: EnrichErrorKind::Query,
        message: "boom".into(),
    }
}

/// Orders 10 (customer 1) and 11 (customer 2), each between users, and an order of no customer.
fn mixed_batch() -> Vec<Change> {
    vec![
        user(0, 20),
        order(1, 10, Some(1)),
        user(2, 21),
        order(3, 11, Some(2)),
        order(4, 12, None),
    ]
}

#[tokio::test]
async fn lookup_error_parks_only_needing_changes() {
    let f = Fixture::new(mixed_batch()).await;
    let enricher = enricher();
    enricher.fail_next(query_error());
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let transform = compile(enriching(false));
    let running = f.spawn(&sink, retry_by_hand(transform, &enricher), &capture);
    f.wait_committed(5).await;
    running.stop().await;

    // Users never needed the lookup; nor did the order without a customer.
    let ids: Vec<_> = delivered(&sink).iter().map(id_of).collect();
    assert_eq!(ids, vec![20, 21, 12]);
    let parked = f.parked().await;
    let offsets: Vec<_> = parked.iter().map(|e| e.log_offset).collect();
    assert_eq!(offsets, vec![Offset(1), Offset(3)]);
    for entry in &parked {
        assert_eq!(entry.status, ParkedStatus::Retrying);
        assert_eq!(entry.attempts, 1);
        assert_eq!(entry.error_info.kind, ErrorKind::Retryable);
        assert_eq!(entry.last_error.as_deref(), Some("enrich customer: boom"));
        assert!(entry.change.enriched.is_none(), "parked as read");
    }
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.enrich.errors", &[P, E, ("kind", "query")]),
        Some(1.0)
    );
    assert_eq!(
        snapshot.counter("walle.parked", &[P, ("status", "retrying")]),
        Some(2.0)
    );

    // Redelivered once the database is back: looked up again, and delivered enriched.
    let ids: Vec<_> = parked.iter().map(|e| e.id).collect();
    f.parking
        .retry_now(PIPELINE, Some(&ids), now_micros())
        .await
        .unwrap();
    let capture = MetricsCapture::new();
    let running = f.spawn(
        &sink,
        retry_by_hand(compile(enriching(false)), &enricher),
        &capture,
    );
    let parking = f.parking.clone();
    wait_until("redelivered", async || {
        parking
            .list(
                PIPELINE,
                ParkedFilter {
                    status: None,
                    partition: None,
                    after: None,
                    limit: 10,
                },
            )
            .await
            .unwrap()
            .is_empty()
    })
    .await;
    running.stop().await;

    let all = delivered(&sink);
    let redelivered: Vec<_> = all[3..]
        .iter()
        .map(|c| (id_of(c), customer_name(c)))
        .collect();
    assert_eq!(
        redelivered,
        vec![
            (10, serde_json::json!("Acme")),
            (11, serde_json::json!("Beta"))
        ]
    );
    assert_eq!(
        enricher.calls()[1],
        ("customer".to_owned(), vec!["1".into(), "2".into()])
    );
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.retries", &[P, ("outcome", "ok")]),
        Some(2.0)
    );
}

#[tokio::test]
async fn lookup_error_holds_the_keys_later_changes() {
    // Order 10 needs the failing lookup; its next change has no customer and needs none, but
    // it must not overtake it.
    let f = Fixture::new(vec![order(0, 10, Some(1)), order(1, 10, None), user(2, 20)]).await;
    let enricher = enricher();
    enricher.fail_next(query_error());
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        retry_by_hand(compile(enriching(false)), &enricher),
        &MetricsCapture::new(),
    );
    f.wait_committed(3).await;
    running.stop().await;

    let ids: Vec<_> = delivered(&sink).iter().map(id_of).collect();
    assert_eq!(ids, vec![20]);
    let parked = f.parked().await;
    let got: Vec<_> = parked
        .iter()
        .map(|e| (e.log_offset, e.status, e.attempts))
        .collect();
    assert_eq!(
        got,
        vec![
            (Offset(0), ParkedStatus::Retrying, 1),
            (Offset(1), ParkedStatus::Retrying, 0),
        ]
    );
}

#[tokio::test]
async fn lookup_error_on_the_retry_path_charges_only_the_head() {
    // Two changes of order 10 are parked (the head retrying, the second behind it).
    let f = Fixture::new(vec![order(0, 10, Some(1)), order(1, 10, Some(2))]).await;
    let enricher = enricher();
    enricher.fail_next(query_error());
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        retry_by_hand(compile(enriching(false)), &enricher),
        &MetricsCapture::new(),
    );
    f.wait_committed(2).await;
    running.stop().await;
    let state = |parked: &[Parked]| -> Vec<_> {
        parked
            .iter()
            .map(|e| (e.log_offset, e.status, e.attempts))
            .collect()
    };
    let parked = f.parked().await;
    assert_eq!(
        state(&parked),
        vec![
            (Offset(0), ParkedStatus::Retrying, 1),
            (Offset(1), ParkedStatus::Retrying, 0),
        ]
    );
    let ids: Vec<_> = parked.iter().map(|e| e.id).collect();

    // Redelivered while the lookup still fails: the head is charged one attempt, the entry
    // behind it is untouched, and nothing is sent. (An operator retry resets the attempts.)
    enricher.fail_next(query_error());
    f.parking
        .retry_now(PIPELINE, Some(&ids), now_micros())
        .await
        .unwrap();
    let before = f.parked().await;
    assert_eq!(before[0].attempts, 0);
    let capture = MetricsCapture::new();
    let running = f.spawn(
        &sink,
        retry_by_hand(compile(enriching(false)), &enricher),
        &capture,
    );
    let fixture = &f;
    wait_until("the head charged", async || {
        fixture.parked().await[0].attempts == 1
    })
    .await;
    running.stop().await;
    let after = f.parked().await;
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].attempts, before[0].attempts + 1);
    assert_eq!(after[0].status, ParkedStatus::Retrying);
    assert_eq!(
        after[0].last_error.as_deref(),
        Some("enrich customer: boom")
    );
    assert_eq!(
        after[1], before[1],
        "the entry behind the head is untouched"
    );
    assert!(delivered(&sink).is_empty(), "nothing sent");
    assert_eq!(enricher.calls().len(), 2);
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.retries", &[P, ("outcome", "retryable")]),
        Some(1.0)
    );

    // Once the lookup works, both are delivered, in order.
    f.parking
        .retry_now(PIPELINE, Some(&ids), now_micros())
        .await
        .unwrap();
    let running = f.spawn(
        &sink,
        retry_by_hand(compile(enriching(false)), &enricher),
        &MetricsCapture::new(),
    );
    wait_until("redelivered", async || fixture.parked().await.is_empty()).await;
    running.stop().await;
    let got: Vec<_> = delivered(&sink)
        .iter()
        .map(|c| (lsn_of(c), customer_name(c)))
        .collect();
    assert_eq!(
        got,
        vec![
            (0, serde_json::json!("Acme")),
            (1, serde_json::json!("Beta"))
        ]
    );
}

#[tokio::test]
async fn lookup_error_at_most_once_tombstones() {
    let f = Fixture::new(mixed_batch()).await;
    let enricher = enricher();
    enricher.fail_next(query_error());
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let cfg = WorkerConfig {
        delivery: DeliveryGuarantee::AtMostOnce,
        ..config(compile(enriching(false)), Some(&enricher))
    };
    let running = f.spawn(&sink, cfg, &capture);
    f.wait_committed(5).await;
    let fixture = &f;
    wait_until("tombstoned", async || fixture.tombstones().await.len() == 2).await;
    running.stop().await;

    let ids: Vec<_> = delivered(&sink).iter().map(id_of).collect();
    assert_eq!(ids, vec![20, 21, 12]);
    assert!(f.parked().await.is_empty());
    let stones = f.tombstones().await;
    let mut got: Vec<_> = stones
        .iter()
        .map(|s| (s.log_offset, s.reason.as_str()))
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![
            (Offset(1), "transform_failed"),
            (Offset(3), "transform_failed")
        ]
    );
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.tombstones", &[P, ("reason", "transform_failed")]),
        Some(2.0)
    );
    assert_eq!(
        snapshot.counter("walle.enrich.errors", &[P, E, ("kind", "query")]),
        Some(1.0)
    );
}

/// A `public.orders` delete of `id` whose `before` is the full row (`REPLICA IDENTITY FULL`).
fn delete(lsn: u64, id: i64, customer: i64) -> Change {
    Change {
        op: Op::Delete,
        before: Some(Row(vec![Value::Int(id), Value::Int(customer)])),
        after: None,
        ..base(lsn, "orders", id)
    }
}

#[tokio::test]
async fn delete_joins_on_before() {
    // `after.customer_id` on a delete: absent, so null and no lookup.
    let f = Fixture::new(vec![delete(0, 10, 1)]).await;
    let enricher = enricher();
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(compile(enriching(false)), Some(&enricher)),
        &MetricsCapture::new(),
    );
    f.wait_committed(1).await;
    running.stop().await;
    assert!(enricher.calls().is_empty());
    let got = delivered(&sink);
    assert_eq!(got.len(), 1);
    assert_eq!(customer_name(&got[0]), serde_json::Value::Null);

    // Reading `before` when there is no `after` joins the deleted row's customer.
    let f = Fixture::new(vec![delete(0, 10, 1)]).await;
    let enricher = self::enricher();
    let sink = Arc::new(RecordingSink::new());
    let transform = compile(TransformConfig {
        enrich: vec![customer(
            "after != null ? after.customer_id : before.customer_id",
            false,
        )],
        ..TransformConfig::default()
    });
    let running = f.spawn(
        &sink,
        config(transform, Some(&enricher)),
        &MetricsCapture::new(),
    );
    f.wait_committed(1).await;
    running.stop().await;
    assert_eq!(
        enricher.calls(),
        vec![("customer".to_owned(), vec!["1".into()])]
    );
    assert_eq!(
        customer_name(&delivered(&sink)[0]),
        serde_json::json!("Acme")
    );
}

/// A `public.orders` delete of `id` under the default `REPLICA IDENTITY`: no `before`, no
/// `after`; the key columns are only in `key`.
fn default_identity_delete(lsn: u64, id: i64) -> Change {
    Change {
        op: Op::Delete,
        before: None,
        after: None,
        ..base(lsn, "orders", id)
    }
}

/// The documented `join_on` forms on a delete under the default identity (R15): the plain
/// `after.customer_id` and the `REPLICA IDENTITY FULL` form give null with no lookup and no
/// error, and `key.id` joins.
#[tokio::test]
async fn default_identity_delete_joins_as_documented() {
    for join_on in [
        "after.customer_id",
        "after != null ? after.customer_id : (before != null ? before.customer_id : null)",
    ] {
        let f = Fixture::new(vec![default_identity_delete(0, 10)]).await;
        let enricher = enricher();
        let sink = Arc::new(RecordingSink::new());
        let transform = compile(TransformConfig {
            enrich: vec![customer(join_on, false)],
            ..TransformConfig::default()
        });
        let running = f.spawn(
            &sink,
            config(transform, Some(&enricher)),
            &MetricsCapture::new(),
        );
        f.wait_committed(1).await;
        running.stop().await;
        assert!(enricher.calls().is_empty(), "{join_on}: no lookup");
        let got = delivered(&sink);
        assert_eq!(got.len(), 1, "{join_on}: delivered");
        assert_eq!(customer_name(&got[0]), serde_json::Value::Null, "{join_on}");
        assert!(f.parked().await.is_empty(), "{join_on}: no error");
    }

    // `key.id` is present on every change, deletes included.
    let f = Fixture::new(vec![default_identity_delete(0, 2)]).await;
    let enricher = enricher();
    let sink = Arc::new(RecordingSink::new());
    let transform = compile(TransformConfig {
        enrich: vec![customer("key.id", false)],
        ..TransformConfig::default()
    });
    let running = f.spawn(
        &sink,
        config(transform, Some(&enricher)),
        &MetricsCapture::new(),
    );
    f.wait_committed(1).await;
    running.stop().await;
    assert_eq!(
        enricher.calls(),
        vec![("customer".to_owned(), vec!["2".into()])]
    );
    assert_eq!(
        customer_name(&delivered(&sink)[0]),
        serde_json::json!("Beta")
    );
}

#[tokio::test]
async fn has_on_a_deleted_row_fails_the_change() {
    // `after` of a delete is null in `join_on` as everywhere: `has()` on it is an error.
    let f = Fixture::new(vec![delete(0, 10, 1), order(1, 11, Some(1))]).await;
    let enricher = enricher();
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let transform = compile(TransformConfig {
        enrich: vec![customer(
            "has(after.customer_id) ? after.customer_id : before.customer_id",
            false,
        )],
        ..TransformConfig::default()
    });
    let running = f.spawn(&sink, config(transform, Some(&enricher)), &capture);
    f.wait_committed(2).await;
    running.stop().await;

    let ids: Vec<_> = delivered(&sink).iter().map(id_of).collect();
    assert_eq!(ids, vec![11]);
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(0));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    let error = parked[0].last_error.as_deref().unwrap();
    assert!(error.starts_with("enrich: join_on: cel: "), "{error}");
    assert_eq!(
        enricher.calls(),
        vec![("customer".to_owned(), vec!["1".into()])]
    );
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter(
            "walle.transform.errors",
            &[P, ("stage", "enrich"), ("action", "dead")]
        ),
        Some(1.0)
    );
}

#[tokio::test]
async fn blocked_keys_are_not_joined() {
    // Order 10 is parked retrying (its lookup failed); its next change, behind it, must not
    // add its customer to the next batch's lookup.
    let f = Fixture::new(vec![order(0, 10, Some(1))]).await;
    let enricher = enricher();
    enricher.fail_next(query_error());
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        retry_by_hand(compile(enriching(false)), &enricher),
        &MetricsCapture::new(),
    );
    f.wait_committed(1).await;
    running.stop().await;
    assert_eq!(f.parked().await.len(), 1);

    append(
        f.log.as_ref(),
        vec![order(1, 10, Some(9)), order(2, 11, Some(2))],
    )
    .await;
    let running = f.spawn(
        &sink,
        retry_by_hand(compile(enriching(false)), &enricher),
        &MetricsCapture::new(),
    );
    f.wait_committed(3).await;
    running.stop().await;

    assert_eq!(
        enricher.calls()[1..],
        [("customer".to_owned(), vec!["2".to_owned()])]
    );
    let ids: Vec<_> = delivered(&sink).iter().map(id_of).collect();
    assert_eq!(ids, vec![11]);
    let parked: Vec<_> = f
        .parked()
        .await
        .iter()
        .map(|e| (e.log_offset, e.attempts))
        .collect();
    assert_eq!(parked, vec![(Offset(0), 1), (Offset(1), 0)]);
}

#[tokio::test]
async fn enriched_in_cel() {
    let f = Fixture::new(vec![order(0, 10, Some(1)), order(1, 11, Some(2))]).await;
    let enricher = enricher();
    let sink = Arc::new(RecordingSink::new());
    let transform = compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.orders".into()],
            compute: [("tier".to_owned(), "enriched.customer.plan".to_owned())].into(),
            ..ColumnRule::default()
        }],
        route: [("topic".to_owned(), "out.enriched.customer.name".to_owned())].into(),
        ..enriching(false)
    });
    let running = f.spawn(
        &sink,
        config(transform, Some(&enricher)),
        &MetricsCapture::new(),
    );
    f.wait_committed(2).await;
    running.stop().await;

    let got: Vec<_> = delivered(&sink)
        .iter()
        .map(|c| {
            let tier = c.after.as_ref().unwrap().0.last().cloned().unwrap();
            let topic = match c.route.as_ref().unwrap().0.get("topic") {
                Some(RouteValue::Text(t)) => t.clone(),
                other => panic!("unexpected topic {other:?}"),
            };
            (tier, topic)
        })
        .collect();
    assert_eq!(
        got,
        vec![
            (Value::Text("gold".into()), "Acme".to_owned()),
            (Value::Text("free".into()), "Beta".to_owned()),
        ]
    );

    let err = Transform::compile(
        &TransformConfig {
            filter: Some("enriched.customer != null".into()),
            ..enriching(false)
        },
        &route_fields(),
    )
    .unwrap_err();
    assert_eq!(err.field, "filter");
    assert_eq!(
        err.message,
        "`enriched` is not available in filter or join_on"
    );
}

#[tokio::test]
async fn no_enrich_no_cost() {
    let changes = || vec![order(0, 10, Some(1)), user(1, 20)];
    // The same changes through a pipeline without `enrich`, with and without an enricher, and
    // through one whose enrichment matches only `orders`.
    let mut payloads = Vec::new();
    for (transform, with_enricher) in [
        (TransformConfig::default(), false),
        (TransformConfig::default(), true),
        (enriching(false), true),
    ] {
        let f = Fixture::new(changes()).await;
        let enricher = enricher();
        let sink = Arc::new(RecordingSink::new());
        let running = f.spawn(
            &sink,
            config(compile(transform), with_enricher.then_some(&enricher)),
            &MetricsCapture::new(),
        );
        f.wait_committed(2).await;
        running.stop().await;
        let bytes: Vec<String> = delivered(&sink)
            .iter()
            .map(|c| serde_json::to_string(&ChangeV1::new(c)).unwrap())
            .collect();
        payloads.push((bytes, enricher.calls().len()));
    }
    let (plain, calls) = &payloads[0];
    assert_eq!(*calls, 0);
    assert!(plain.iter().all(|p| !p.contains("enriched")), "{plain:?}");
    assert_eq!(payloads[1], (plain.clone(), 0), "no enrich: never called");
    // The user, whose table no enrichment matches, keeps its bytes.
    let (enriched, calls) = &payloads[2];
    assert_eq!(*calls, 1);
    assert_eq!(enriched[1], plain[1]);
    assert_ne!(enriched[0], plain[0]);
}

#[tokio::test]
async fn retry_path_re_enriches() {
    // The sink fails order 10 once; by its redelivery the customer row has changed (E5, E7:
    // fresh data).
    let f = Fixture::new(vec![order(0, 10, Some(1))]).await;
    let enricher = enricher();
    let sink = Arc::new(
        RecordingSink::new()
            .failing(|_, earlier| (earlier == 0).then(|| SinkError::retryable("sink down"))),
    );
    let running = f.spawn(
        &sink,
        retry_by_hand(compile(enriching(false)), &enricher),
        &MetricsCapture::new(),
    );
    f.wait_committed(1).await;
    running.stop().await;
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert!(parked[0].change.enriched.is_none(), "parked as read");

    enricher.insert(
        "customer",
        "1",
        serde_json::json!({"id": 1, "name": "Acme Corp", "plan": "gold"}),
    );
    f.parking
        .retry_now(PIPELINE, Some(&[parked[0].id]), now_micros())
        .await
        .unwrap();
    let running = f.spawn(
        &sink,
        retry_by_hand(compile(enriching(false)), &enricher),
        &MetricsCapture::new(),
    );
    let fixture = &f;
    wait_until("redelivered", async || fixture.parked().await.is_empty()).await;
    running.stop().await;

    assert_eq!(enricher.calls().len(), 2);
    let sent: Vec<_> = sink
        .deliveries()
        .into_iter()
        .flat_map(|d| d.changes)
        .map(|c| customer_name(&c))
        .collect();
    assert_eq!(
        sent,
        vec![serde_json::json!("Acme"), serde_json::json!("Acme Corp")]
    );
}

#[tokio::test]
async fn exactly_once_happy_path_enriches() {
    // The failure semantics under `exactly_once` are tested in `tests/exactly_once.rs`.
    let f = Fixture::new(five_orders()).await;
    let enricher = enricher();
    let sink = Arc::new(MemoryTxnSink::new());
    let cfg = WorkerConfig {
        delivery: DeliveryGuarantee::ExactlyOnce,
        ..config(compile(enriching(false)), Some(&enricher))
    };
    let worker = Worker::exactly_once(
        f.log.clone(),
        f.parking.clone(),
        f.registry.clone(),
        sink.clone(),
        cfg,
    );
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let running = Running {
        shutdown,
        handle: tokio::spawn(async move { worker.run(token).await }),
    };
    let probe = sink.clone();
    wait_until("committed at the sink", async || {
        probe.committed(0).is_some_and(|c| c.next == Offset(5))
    })
    .await;
    running.stop().await;

    let names: Vec<_> = sink.visible(0).iter().map(customer_name).collect();
    assert_eq!(
        names,
        vec![
            serde_json::json!("Acme"),
            serde_json::json!("Acme"),
            serde_json::json!("Beta"),
            serde_json::Value::Null,
            serde_json::Value::Null,
        ]
    );
    assert_eq!(enricher.calls().len(), 1);
}
