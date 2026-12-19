//! `walle_worker::chain`: the worker's stages on a list of changes, delivering nothing. The same
//! changes give the same outputs through a worker and through a `Chain`; an enrichment outage
//! and a Python timeout are `WouldRetry`; the chain's stuck calls are its own; `staged` is what
//! step 5 receives. The lsn of a change equals its offset.

use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::payload::ChangeV1;
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_core::{
    Change, EnrichError, EnrichErrorKind, Kill, Op, Position, PythonError, Row, SourceId, Value,
};
use walle_telemetry::WorkerMetrics;
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_testkit::{
    FakePython, MemoryEnricher, MemoryLog, MemoryParking, MemorySchemaRegistry, RecordingSink,
    python_out,
};
use walle_transform::{
    ColumnRule, EnrichConfig, ExplodeSpec, FilterReason, MaskSpec, Stage, Transform,
    TransformConfig,
};
use walle_worker::chain::{Chain, Trial, TrialOutcome};
use walle_worker::{SchemaCache, Worker, WorkerConfig};

const PIPELINE: &str = "p";
const P: (&str, &str) = ("pipeline", PIPELINE);
const TIMEOUT: Duration = Duration::from_millis(50);
const PHONE: &str = "5550001234";

fn id_of(c: &Change) -> i64 {
    match c.key.0[0] {
        Value::Int(k) => k,
        ref other => panic!("unexpected key {other:?}"),
    }
}

/// A `public.orders` insert at `lsn`: `after` is `(id, customer_id, phone, items)`.
fn order(lsn: u64, id: i64, customer: Option<i64>, items: &[i64]) -> Change {
    Change {
        table: "orders".into(),
        after: Some(Row(vec![
            Value::Int(id),
            customer.map_or(Value::Null, Value::Int),
            Value::Text(format!("{PHONE}{id:02}")),
            Value::Array(items.iter().map(|i| Value::Int(*i)).collect()),
        ])),
        ..walle_testkit::change("s", lsn, id)
    }
}

/// Registers `public.orders (id key, customer_id, phone, items)` as version 1.
async fn registry() -> Arc<MemorySchemaRegistry> {
    let registry = Arc::new(MemorySchemaRegistry::new());
    let column = |name: &str, type_name: &str, key: Option<u16>| Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable: key.is_none(),
        key_ordinal: key,
        source: serde_json::Value::Null,
    };
    let version = registry
        .register(NewSchema {
            source_id: SourceId::from("s"),
            namespace: "public".into(),
            table: "orders".into(),
            columns: vec![
                column("id", "int8", Some(1)),
                column("customer_id", "int8", None),
                column("phone", "text", None),
                column("items", "_int8", None),
            ],
            first_position: Position::postgres(0, 0),
        })
        .await
        .unwrap()
        .version;
    assert_eq!(version, 1);
    registry
}

/// `changes` with their schemas, as the worker resolves them.
async fn resolved(registry: &Arc<MemorySchemaRegistry>, mut changes: Vec<Change>) -> Vec<Change> {
    SchemaCache::new(Arc::clone(registry) as _)
        .resolve(&mut changes)
        .await
        .unwrap();
    changes
}

fn customer() -> EnrichConfig {
    EnrichConfig {
        name: "customer".into(),
        tables: vec!["public.orders".into()],
        query: "SELECT id, name FROM customers WHERE id = ANY($1::int8[])".into(),
        key: "id".into(),
        join_on: "after.customer_id".into(),
        required: false,
        dsn: None,
        timeout: EnrichConfig::default_timeout(),
        max_connections: EnrichConfig::default_max_connections(),
    }
}

/// Customers 1 and 2; none for 0.
fn enricher() -> Arc<MemoryEnricher> {
    let enricher = Arc::new(MemoryEnricher::new());
    enricher.insert(
        "customer",
        "1",
        serde_json::json!({"id": 1, "name": "Acme"}),
    );
    enricher.insert(
        "customer",
        "2",
        serde_json::json!({"id": 2, "name": "Beta"}),
    );
    enricher
}

/// The phone masked to its last 4 characters, and the order's items exploded into `item`.
fn mask_and_explode() -> ColumnRule {
    ColumnRule {
        tables: vec!["public.orders".into()],
        mask: [(
            "phone".to_owned(),
            MaskSpec {
                keep_first: 0,
                keep_last: 4,
            },
        )]
        .into(),
        explode: Some(ExplodeSpec {
            expr: "after.items".into(),
            r#as: "item".into(),
        }),
        ..ColumnRule::default()
    }
}

fn compile(config: TransformConfig) -> Arc<Transform> {
    Arc::new(Transform::compile(&config, &[]).unwrap())
}

fn chain(
    transform: &Arc<Transform>,
    enricher: Option<Arc<MemoryEnricher>>,
    python: Option<Arc<FakePython>>,
    capture: &MetricsCapture,
) -> Chain {
    Chain::new(
        PIPELINE,
        Arc::clone(transform),
        enricher.map(|e| e as _),
        python.map(|p| p as _),
        &[],
        1,
        &capture.meter(),
    )
}

fn worker_config(
    transform: &Arc<Transform>,
    enricher: Option<Arc<MemoryEnricher>>,
    python: Option<Arc<FakePython>>,
) -> WorkerConfig {
    WorkerConfig {
        transform: Arc::clone(transform),
        enricher: enricher.map(|e| e as _),
        python: python.map(|p| p as _),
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

fn json(c: &Change) -> String {
    serde_json::to_string(&ChangeV1::new(c)).unwrap()
}

fn sum(snapshot: &Snapshot, name: &str, labels: &[&[(&str, &str)]]) -> f64 {
    labels
        .iter()
        .filter_map(|l| snapshot.counter(name, l))
        .sum()
}

/// A gate a fake call blocks on until the test opens it.
#[derive(Default)]
struct Gate {
    open: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn wait(&self) {
        let mut open = self.open.lock().unwrap();
        while !*open {
            open = self.changed.wait(open).unwrap();
        }
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

async fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The same 50 changes through a worker (a memory log, a recording sink) and through a chain
/// give the same outputs, byte for byte and in order, and the same filtered and failed counts.
#[tokio::test]
async fn chain_matches_worker_outputs() {
    let changes: Vec<Change> = (1..=50)
        .map(|id| {
            let items: Vec<i64> = match id {
                _ if id % 7 == 0 => vec![],
                _ if id % 3 == 0 => vec![id * 10, id * 10 + 1],
                _ => vec![id * 10],
            };
            order(id as u64 - 1, id, Some(id % 3), &items)
        })
        .collect();
    let transform = compile(TransformConfig {
        filter: Some("after.id % 10 != 0".into()),
        columns: vec![mask_and_explode()],
        enrich: vec![customer()],
        ..TransformConfig::default()
    });
    let python = Arc::new(
        FakePython::new()
            .function("tag", Duration::from_secs(5), |c| match id_of(c) {
                id if id % 11 == 0 => Err(PythonError::failed("eleven")),
                id if id % 13 == 0 => Ok(vec![]),
                _ => {
                    let mut out = c.clone();
                    if let Some(after) = out.after.as_mut() {
                        after.0[0] = Value::Int(id_of(c) * 1000);
                    }
                    Ok(vec![python_out(out)])
                }
            })
            .batch_function("batch", Duration::from_secs(5), |changes| {
                Ok(changes
                    .iter()
                    .map(|c| Ok(vec![python_out(c.clone())]))
                    .collect())
            }),
    );
    let registry = registry().await;

    // Through the worker.
    let log = Arc::new(MemoryLog::new(1));
    log.append(
        &WriterLease {
            writer: "test".into(),
            epoch: 1,
        },
        0,
        changes.clone(),
    )
    .await
    .unwrap();
    let sink = Arc::new(RecordingSink::new());
    let worker_capture = MetricsCapture::new();
    let worker = Worker::new(
        log.clone(),
        Arc::new(MemoryParking::new()),
        registry.clone(),
        sink.clone(),
        worker_config(&transform, Some(enricher()), Some(Arc::clone(&python))),
    )
    .with_metrics(WorkerMetrics::new(&worker_capture.meter()));
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    let deadline = Instant::now() + Duration::from_secs(5);
    while log.committed(&ConsumerGroup("g".into()), 0).await.unwrap() != Some(Offset(50)) {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the worker"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    shutdown.cancel();
    handle.await.unwrap().unwrap();
    let delivered: Vec<String> = sink
        .deliveries()
        .into_iter()
        .flat_map(|d| d.changes)
        .map(|c| json(&c))
        .collect();
    let snapshot = worker_capture.collect().await;
    let worker_filtered = sum(
        &snapshot,
        "walle.filtered",
        &[
            &[P, ("reason", "filter")],
            &[P, ("reason", "explode_empty")],
            &[P, ("reason", "python")],
        ],
    );
    let worker_failed = sum(
        &snapshot,
        "walle.transform.errors",
        &[&[P, ("stage", "python"), ("action", "dead")]],
    );

    // Through the chain.
    let capture = MetricsCapture::new();
    let chain = chain(&transform, Some(enricher()), Some(python), &capture);
    let trials = chain.try_changes(resolved(&registry, changes).await).await;
    assert_eq!(trials.len(), 50, "one trial per change");
    let mut outputs = Vec::new();
    let (mut filtered, mut failed) = (0.0, 0.0);
    for trial in &trials {
        match &trial.outcome {
            TrialOutcome::Delivered(o) => outputs.extend(o.as_slice().iter().map(json)),
            TrialOutcome::Filtered(_) => filtered += 1.0,
            TrialOutcome::Failed(_) => failed += 1.0,
            TrialOutcome::WouldRetry(reason) => panic!("unexpected retry: {reason}"),
        }
    }

    assert!(!delivered.is_empty());
    assert_eq!(outputs, delivered, "the same outputs, in order");
    assert!(filtered > 0.0 && failed > 0.0);
    assert_eq!(filtered, worker_filtered);
    assert_eq!(failed, worker_failed);
    // The chain records nothing under the pipeline's metrics.
    let mine = capture.collect().await;
    assert_eq!(
        mine.counter("walle.filtered", &[P, ("reason", "filter")]),
        None
    );
}

/// A failing lookup is `WouldRetry` naming the enrichment, for the changes that needed it only:
/// a null join value needs no lookup.
#[tokio::test]
async fn chain_reports_enrichment_outage_as_would_retry() {
    let registry = registry().await;
    let transform = compile(TransformConfig {
        enrich: vec![customer()],
        ..TransformConfig::default()
    });
    let enricher = enricher();
    enricher.fail_next(EnrichError {
        kind: EnrichErrorKind::Connect,
        message: "connection refused".into(),
    });
    let capture = MetricsCapture::new();
    let chain = chain(&transform, Some(Arc::clone(&enricher)), None, &capture);
    let changes = resolved(
        &registry,
        vec![order(0, 1, Some(1), &[1]), order(1, 2, None, &[2])],
    )
    .await;
    let trials = chain.try_changes(changes.clone()).await;

    assert_eq!(trials.len(), 2);
    match &trials[0].outcome {
        TrialOutcome::WouldRetry(reason) => {
            assert!(reason.contains("enrich"), "{reason}");
            assert!(reason.contains("connection refused"), "{reason}");
        }
        other => panic!("expected would_retry, got {other:?}"),
    }
    assert!(trials[0].staged.is_empty(), "never reached step 5");
    assert!(
        matches!(&trials[1].outcome, TrialOutcome::Delivered(o) if o.len() == 1),
        "no lookup needed: {:?}",
        trials[1].outcome
    );

    // `staged` lists the change it could not stage instead of dropping it silently (P8).
    enricher.fail_next(EnrichError {
        kind: EnrichErrorKind::Connect,
        message: "connection refused".into(),
    });
    let staged = chain.staged(changes).await;
    assert_eq!(staged.changes.len(), 1);
    assert_eq!(id_of(&staged.changes[0]), 2);
    assert_eq!(staged.skipped.len(), 1);
    assert_eq!(staged.skipped[0].index, 0);
    assert_eq!(staged.skipped[0].kind, "would_retry", "no message text");
    assert!(
        staged.skipped[0].reason.contains("connection refused"),
        "{:?}",
        staged.skipped
    );
}

/// P12: a lookup error of kind `Query` (an invalid query, which a worker's start refuses) fails
/// the dry run's changes at stage `enrich`; `Timeout` and `Connect` would retry.
#[tokio::test]
async fn chain_fails_invalid_enrichment_query_at_enrich() {
    let registry = registry().await;
    let transform = compile(TransformConfig {
        enrich: vec![customer()],
        ..TransformConfig::default()
    });
    let enricher = enricher();
    let capture = MetricsCapture::new();
    let chain = chain(&transform, Some(Arc::clone(&enricher)), None, &capture);
    let changes = resolved(&registry, vec![order(0, 1, Some(1), &[1])]).await;

    enricher.fail_next(EnrichError {
        kind: EnrichErrorKind::Query,
        message: "column \"nickname\" does not exist".into(),
    });
    let trials = chain.try_changes(changes.clone()).await;
    match &trials[0].outcome {
        TrialOutcome::Failed(error) => {
            assert_eq!(error.stage, Stage::Enrich);
            assert_eq!(
                error.message,
                "enrich customer: column \"nickname\" does not exist"
            );
        }
        other => panic!("expected failed, got {other:?}"),
    }
    assert!(trials[0].staged.is_empty(), "never reached step 5");

    for kind in [EnrichErrorKind::Timeout, EnrichErrorKind::Connect] {
        enricher.fail_next(EnrichError {
            kind,
            message: "down".into(),
        });
        let trials = chain.try_changes(changes.clone()).await;
        assert!(
            matches!(&trials[0].outcome, TrialOutcome::WouldRetry(r) if r == "enrich customer: down"),
            "{kind:?}: {:?}",
            trials[0].outcome
        );
    }
}

/// Runs `worker` until it committed `end` on partition 0 of `log`, then stops it.
async fn run_worker(worker: Worker, log: &MemoryLog, end: u64) {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    let deadline = Instant::now() + Duration::from_secs(5);
    while log.committed(&ConsumerGroup("g".into()), 0).await.unwrap() != Some(Offset(end)) {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the worker"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    shutdown.cancel();
    handle.await.unwrap().unwrap();
}

/// A Python call past its timeout is `WouldRetry`, counted against the chain's own stuck
/// budget: a worker sharing the same step sees no stuck call, never writes the pipeline's gauge,
/// and still delivers while the chain is at its cap. At its cap the chain is busy, until the
/// call returns.
#[tokio::test]
async fn chain_python_timeout_is_would_retry_and_isolated() {
    let registry = registry().await;
    let gate = Arc::new(Gate::default());
    // Hangs for order 1 only, the chain's first input.
    let python = Arc::new(FakePython::new().function("slow", TIMEOUT, {
        let gate = Arc::clone(&gate);
        move |c| {
            if id_of(c) == 1 {
                gate.wait();
            }
            Ok(vec![python_out(c.clone())])
        }
    }));
    let transform = Arc::new(Transform::identity());
    let capture = MetricsCapture::new();
    let chain = chain(&transform, None, Some(Arc::clone(&python)), &capture);
    assert!(!chain.busy_stuck());

    let changes = resolved(
        &registry,
        vec![order(0, 1, None, &[]), order(1, 2, None, &[])],
    )
    .await;
    let trials = chain.try_changes(changes).await;

    assert_eq!(trials.len(), 2);
    let reasons: Vec<&str> = trials
        .iter()
        .map(|t| match &t.outcome {
            TrialOutcome::WouldRetry(reason) => reason.as_str(),
            other => panic!("expected would_retry, got {other:?}"),
        })
        .collect();
    assert_eq!(
        reasons,
        [
            "python function slow timed out after 50ms",
            "dry runs are busy (stuck calls)"
        ]
    );
    assert_eq!(trials[0].staged.len(), 1, "it reached step 5");
    assert!(chain.busy_stuck(), "at the cap of 1");

    // A worker on the same step, while the chain is at its cap: its own budget, and it delivers.
    let log = Arc::new(MemoryLog::new(1));
    log.append(
        &WriterLease {
            writer: "test".into(),
            epoch: 1,
        },
        0,
        vec![order(0, 3, None, &[])],
    )
    .await
    .unwrap();
    let sink = Arc::new(RecordingSink::new());
    let worker_capture = MetricsCapture::new();
    let worker = Worker::new(
        log.clone(),
        Arc::new(MemoryParking::new()),
        registry.clone(),
        sink.clone(),
        worker_config(&transform, None, Some(Arc::clone(&python))),
    )
    .with_metrics(WorkerMetrics::new(&worker_capture.meter()));
    let status = worker.python_status();
    assert_eq!(status.stuck_calls(), 0, "the worker's own");
    run_worker(worker, &log, 1).await;
    let delivered: Vec<i64> = sink
        .deliveries()
        .into_iter()
        .flat_map(|d| d.changes)
        .map(|c| id_of(&c))
        .collect();
    assert_eq!(
        delivered,
        [3],
        "the worker delivers while the chain is at its cap"
    );
    assert_eq!(status.stuck_calls(), 0);
    assert_eq!(status.degraded_reason(), None);
    assert!(chain.busy_stuck(), "still at the chain's cap");

    let snapshot = capture.collect().await;
    assert_eq!(snapshot.gauge("walle.devloop.stuck_calls", &[P]), Some(1.0));
    assert_eq!(snapshot.gauge("walle.python.stuck_calls", &[P]), None);
    let worker_snapshot = worker_capture.collect().await;
    assert_ne!(
        worker_snapshot.gauge("walle.python.stuck_calls", &[P]),
        Some(1.0)
    );

    gate.open();
    wait_until("the stuck call returned", || !chain.busy_stuck()).await;
}

/// A whole-batch timeout (a batch function) that leaves the chain at its cap: every input of
/// the abandoned run would retry for the timeout, not as busy.
#[tokio::test]
async fn chain_whole_batch_timeout_at_cap_names_the_timeout() {
    let registry = registry().await;
    let gate = Arc::new(Gate::default());
    let python = Arc::new(FakePython::new().batch_function("slow", TIMEOUT, {
        let gate = Arc::clone(&gate);
        move |changes| {
            gate.wait();
            Ok(changes
                .iter()
                .map(|c| Ok(vec![python_out(c.clone())]))
                .collect())
        }
    }));
    let transform = Arc::new(Transform::identity());
    let capture = MetricsCapture::new();
    let chain = chain(&transform, None, Some(python), &capture);
    let changes = resolved(
        &registry,
        vec![order(0, 1, None, &[]), order(1, 2, None, &[])],
    )
    .await;
    let trials = chain.try_changes(changes).await;

    assert_eq!(trials.len(), 2);
    for trial in &trials {
        match &trial.outcome {
            TrialOutcome::WouldRetry(reason) => {
                assert_eq!(reason, "python function slow timed out after 50ms");
            }
            other => panic!("expected would_retry, got {other:?}"),
        }
    }
    assert!(chain.busy_stuck());
    gate.open();
    wait_until("the stuck call returned", || !chain.busy_stuck()).await;
}

/// A call killed under its function (plan 16e) would retry, naming the kill, and the other
/// inputs go on; a batch call of more than one change killed past its timeout halves the run, as
/// an abandoned one would, but nothing is stuck.
#[tokio::test]
async fn chain_python_kill_is_would_retry() {
    let registry = registry().await;
    let transform = Arc::new(Transform::identity());
    let changes = resolved(
        &registry,
        vec![order(0, 1, None, &[]), order(1, 2, None, &[])],
    )
    .await;

    let per_change = Arc::new(
        FakePython::new().function("tag", TIMEOUT, |c| match id_of(c) {
            1 => Err(PythonError::killed(Kill::Crash, "tag: the worker crashed")),
            _ => Ok(vec![python_out(c.clone())]),
        }),
    );
    let capture = MetricsCapture::new();
    let trials = chain(&transform, None, Some(per_change), &capture)
        .try_changes(changes.clone())
        .await;
    assert!(
        matches!(&trials[0].outcome, TrialOutcome::WouldRetry(r) if r == "tag: the worker crashed"),
        "{:?}",
        trials[0].outcome
    );
    assert!(matches!(trials[1].outcome, TrialOutcome::Delivered(_)));

    let batch = Arc::new(
        FakePython::new()
            .batch_function("slow", TIMEOUT, |changes| match changes.len() {
                1 => Ok(changes
                    .iter()
                    .map(|c| Ok(vec![python_out(c.clone())]))
                    .collect()),
                _ => Err(PythonError::killed(Kill::Timeout, "slow: killed past 50ms")),
            })
            .kills_on_timeout(true),
    );
    let chain = chain(&transform, None, Some(Arc::clone(&batch)), &capture);
    let trials = chain.try_changes(changes).await;
    for trial in &trials {
        assert!(
            matches!(trial.outcome, TrialOutcome::Delivered(_)),
            "{:?}",
            trial.outcome
        );
    }
    let sizes: Vec<usize> = batch.batch_calls().iter().map(|(_, c)| c.len()).collect();
    assert_eq!(sizes, [2, 1, 1], "halved after the kill");
    assert!(!chain.busy_stuck(), "nothing stuck");
}

/// `staged` is the change as step 5 receives it: the masked value, never the raw one; every
/// output of an `explode`; nothing for a filtered change.
#[tokio::test]
async fn staged_is_step_five_input() {
    let registry = registry().await;
    let transform = compile(TransformConfig {
        filter: Some("after.id != 2".into()),
        columns: vec![mask_and_explode()],
        ..TransformConfig::default()
    });
    let capture = MetricsCapture::new();
    let chain = chain(&transform, None, None, &capture);
    let changes = resolved(
        &registry,
        vec![order(0, 1, None, &[10, 11, 12]), order(1, 2, None, &[20])],
    )
    .await;

    // A truncate and a message are not Python inputs: left out, never skipped.
    let mut with_others = changes.clone();
    for (i, op) in [Op::Truncate, Op::Message].into_iter().enumerate() {
        with_others.insert(
            i,
            Change {
                op,
                after: None,
                ..order(9, 9, None, &[])
            },
        );
    }
    let staged = chain.staged(with_others).await;
    assert_eq!(staged.skipped, []);
    assert_eq!(staged.changes.len(), 3);

    let staged = chain.staged(changes.clone()).await;
    assert_eq!(staged.skipped, [], "a filtered change is not skipped");
    let staged = staged.changes;
    assert_eq!(
        staged.len(),
        3,
        "every output of the explode, none of the filtered"
    );
    assert!(staged.iter().all(|c| id_of(c) == 1));
    for c in &staged {
        let text = json(c);
        assert!(
            text.contains(r#""phone":{"t":"text","v":"****3401"}"#),
            "{text}"
        );
        assert!(!text.contains(PHONE), "never the raw value: {text}");
    }

    let trials: Vec<Trial> = chain.try_changes(changes).await;
    assert_eq!(trials[0].staged, staged);
    assert!(matches!(
        trials[1].outcome,
        TrialOutcome::Filtered(FilterReason::Filter)
    ));
    assert!(trials[1].staged.is_empty());
}
