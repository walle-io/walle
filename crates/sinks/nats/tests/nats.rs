//! `NatsSink` against a real server (Docker). Run with `cargo test -p walle-sink-nats --
//! --ignored`. One container per test; streams are created by the tests.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};
use walle_core::payload::{
    ChangeV1, HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_ORIGIN, HEADER_PAYLOAD_VERSION,
    HEADER_SCHEMA_VERSION, HEADER_SOURCE, HEADER_TRACEPARENT, hex,
};
use walle_core::sink::{
    AlwaysValid, BatchOutcome, Delivery, ErrorClass, Sink, SinkError, SinkFactory,
};
use walle_core::{Change, Route, RouteValue, Row, Value};
use walle_sink_nats::testing::{StoredMessage, StreamOpts, connect, create_stream, read_all};
use walle_sink_nats::{NatsConfig, NatsSink, NatsSinkFactory, key_token};
use walle_telemetry::NatsMetrics;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::change;
use walle_testkit::nats::{NatsContainer, NatsServerConfig, TlsMaterial};
use walle_testkit::sink_conformance::{run_all, sample_changes};

/// A sink for `url` and `subject`, with extra config fields merged in.
fn sink(url: &str, subject: &str, extra: Json) -> NatsSink {
    sink_with_metrics(url, subject, extra, &MetricsCapture::new())
}

fn sink_with_metrics(url: &str, subject: &str, extra: Json, capture: &MetricsCapture) -> NatsSink {
    let mut config = json!({ "servers": url, "subject": subject });
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        config[k] = v;
    }
    NatsSink::with_metrics(
        NatsConfig::from_value(config).unwrap(),
        NatsMetrics::new(&capture.meter()),
    )
    .unwrap()
}

/// A plain server with stream `name` binding `subjects`.
async fn server_with_stream(name: &str, subjects: &[&str], opts: StreamOpts) -> NatsContainer {
    let nats = NatsContainer::start().await;
    let c = connect(&nats.url()).await;
    create_stream(c.jetstream(), name, subjects, opts).await;
    nats
}

async fn stored(nats: &NatsContainer, stream: &str) -> Vec<StoredMessage> {
    read_all(connect(&nats.url()).await.jetstream(), stream).await
}

fn id(c: &Change) -> String {
    hex(&c.idempotency_key())
}

fn assert_all_ok(outcome: &[Result<(), SinkError>]) {
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
}

fn routed(c: &mut Change, subject: Option<&str>, headers: &[(&str, &str)]) {
    let mut fields = std::collections::BTreeMap::new();
    if let Some(s) = subject {
        fields.insert("subject".to_owned(), RouteValue::Text(s.to_owned()));
    }
    if !headers.is_empty() {
        fields.insert(
            "headers".to_owned(),
            RouteValue::Map(
                headers
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
            ),
        );
    }
    c.route = Some(Arc::new(Route(fields)));
}

fn large_change(lsn: u64, key: i64, bytes: usize) -> Change {
    let mut c = change("src", lsn, key);
    c.after = Some(Row(vec![Value::Int(key), Value::Text("x".repeat(bytes))]));
    c
}

fn tls_fixture(name: &str) -> String {
    std::fs::read_to_string(fixtures().join("tls").join(name)).expect("tls fixture")
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testkit/fixtures/nats")
}

fn tls_material() -> TlsMaterial {
    TlsMaterial {
        ca_pem: tls_fixture("ca.pem"),
        server_cert_pem: tls_fixture("server.pem"),
        server_key_pem: tls_fixture("server.key"),
        client_cert_pem: tls_fixture("client.pem"),
        client_key_pem: tls_fixture("client.key"),
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn conformance() {
    let nats = server_with_stream("CONF", &["conf"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "conf", json!({}));
    run_all(
        &sink,
        NatsSinkFactory::default().capabilities(),
        sample_changes(),
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn record_shape() {
    let nats = server_with_stream("SHAPE", &["shape.>"], StreamOpts::default()).await;
    let sink = sink(
        &nats.url(),
        "shape.{source}.{table}",
        json!({ "stream": "SHAPE" }),
    );
    let batch = sample_changes();
    assert_all_ok(&sink.deliver(&batch).await);

    let messages = stored(&nats, "SHAPE").await;
    assert_eq!(messages.len(), batch.len());
    // Stored in per-key order; across keys, publishes interleave.
    for c in &batch {
        let m = messages
            .iter()
            .find(|m| m.header(HEADER_IDEMPOTENCY_KEY) == Some(id(c).as_str()))
            .expect("message of the change");
        assert_eq!(m.subject, "shape.src.t");
        let payload: Json = serde_json::from_slice(&m.payload).unwrap();
        assert_eq!(payload, serde_json::to_value(ChangeV1::new(c)).unwrap());
        assert_eq!(
            m.payload.as_ref(),
            serde_json::to_vec(&ChangeV1::new(c)).unwrap()
        );
        let op = serde_json::to_value(c.op).unwrap();
        let mut got: Vec<(String, String)> = m
            .headers
            .iter()
            .flat_map(|(name, values)| {
                values.iter().map(move |v| {
                    (
                        <_ as AsRef<str>>::as_ref(name).to_owned(),
                        v.as_str().to_owned(),
                    )
                })
            })
            .collect();
        got.sort();
        let mut expected: Vec<(String, String)> = [
            (HEADER_IDEMPOTENCY_KEY, id(c)),
            (HEADER_SCHEMA_VERSION, "1".into()),
            (HEADER_OP, op.as_str().unwrap().to_owned()),
            (HEADER_ORIGIN, "stream".into()),
            (HEADER_SOURCE, "src".into()),
            (HEADER_PAYLOAD_VERSION, "1".into()),
            ("Nats-Msg-Id", id(c)),
            ("Nats-Expected-Stream", "SHAPE".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        expected.sort();
        assert_eq!(got, expected);
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn fenced_record_shape_carries_partition_epoch_and_offset() {
    let nats = server_with_stream("FSHAPE", &["fshape.>"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "fshape.{table}", json!({ "stream": "FSHAPE" }));
    let batch = sample_changes();
    let offsets: Vec<u64> = (0..batch.len() as u64).map(|i| 100 + i).collect();
    let delivery = Delivery {
        pipeline: "p",
        partition: 2,
        epoch: 7,
        offsets: &offsets,
        fence: &AlwaysValid,
    };
    assert_all_ok(&sink.deliver_fenced(&batch, delivery).await);

    let messages = stored(&nats, "FSHAPE").await;
    assert_eq!(messages.len(), batch.len());
    for (c, offset) in batch.iter().zip(&offsets) {
        let m = messages
            .iter()
            .find(|m| m.header(HEADER_IDEMPOTENCY_KEY) == Some(id(c).as_str()))
            .expect("message of the change");
        assert_eq!(
            m.payload.as_ref(),
            serde_json::to_vec(&ChangeV1::with_offset(c, Some(*offset))).unwrap()
        );
        assert_eq!(m.header("walle-pipeline"), Some("p"));
        assert_eq!(m.header("walle-partition"), Some("2"));
        assert_eq!(m.header("walle-epoch"), Some("7"));
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn per_key_order_on_one_subject() {
    let nats = server_with_stream("ORDER", &["order.>"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "order.{key}", json!({}));
    let batch: Vec<Change> = (0..2_000u64)
        .map(|i| change("src", i + 1, (i % 20) as i64))
        .collect();
    assert_all_ok(&sink.deliver(&batch).await);

    let messages = stored(&nats, "ORDER").await;
    assert_eq!(messages.len(), 2_000);
    let mut by_subject: HashMap<&str, Vec<&str>> = HashMap::new();
    for m in &messages {
        by_subject
            .entry(m.subject.as_str())
            .or_default()
            .push(m.header(HEADER_IDEMPOTENCY_KEY).unwrap());
    }
    assert_eq!(by_subject.len(), 20);
    for c in &batch[..20] {
        let subject = format!("order.{}", key_token(c));
        let sent: Vec<String> = batch
            .iter()
            .filter(|o| o.group_key() == c.group_key())
            .map(id)
            .collect();
        assert_eq!(by_subject[subject.as_str()], sent, "{subject}");
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn template_routes_per_table() {
    let nats = server_with_stream("TABLES", &["tables.>"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "tables.{table}", json!({}));
    let mut a = change("src", 1, 1);
    a.table = "a".into();
    let mut b = change("src", 2, 2);
    b.table = "b".into();
    assert_all_ok(&sink.deliver(&[a.clone(), b.clone()]).await);

    let messages = stored(&nats, "TABLES").await;
    let got: Vec<(&str, &str)> = messages
        .iter()
        .map(|m| {
            (
                m.subject.as_str(),
                m.header(HEADER_IDEMPOTENCY_KEY).unwrap(),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![("tables.a", id(&a).as_str()), ("tables.b", id(&b).as_str())]
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn route_subject_and_headers() {
    let nats = server_with_stream("ROUTED", &["routed.>"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "routed.default", json!({}));
    let mut a = change("src", 1, 1);
    routed(&mut a, Some("routed.a"), &[("x-route", "a")]);
    let mut b = change("src", 2, 2);
    routed(&mut b, None, &[("x-route", "b")]);
    assert_all_ok(&sink.deliver(&[a.clone(), b.clone()]).await);

    let messages = stored(&nats, "ROUTED").await;
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].subject, "routed.a");
    assert_eq!(messages[0].header("x-route"), Some("a"));
    assert_eq!(messages[1].subject, "routed.default");
    assert_eq!(messages[1].header("x-route"), Some("b"));
}

/// Review Focus 1: a change whose table cannot be a subject token is `Fatal` alone.
#[tokio::test]
#[ignore = "needs Docker"]
async fn illegal_token_change_fails_alone() {
    let nats = server_with_stream("ILLEGAL", &["cdc.>"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "cdc.{table}", json!({}));
    let mut k1 = change("src", 1, 1);
    k1.table = "a".into();
    let mut bad = change("src", 2, 2);
    bad.table = "my table".into();
    let mut k3 = change("src", 3, 3);
    k3.table = "a".into();

    let outcome = sink.deliver(&[k1.clone(), bad, k3.clone()]).await;
    assert!(outcome[0].is_ok(), "{outcome:?}");
    let err = outcome[1].as_ref().unwrap_err();
    assert_eq!(err.class, ErrorClass::Fatal);
    assert!(err.message.contains("cdc.my table"), "{}", err.message);
    assert!(outcome[2].is_ok(), "{outcome:?}");
    let ids: Vec<String> = stored(&nats, "ILLEGAL")
        .await
        .iter()
        .map(|m| m.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_owned())
        .collect();
    assert_eq!(ids, vec![id(&k1), id(&k3)]);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn payload_over_max_payload_is_fatal() {
    let nats = NatsContainer::start_with(NatsServerConfig::Custom("max_payload: 4KB".into())).await;
    let c = connect(&nats.url()).await;
    create_stream(c.jetstream(), "BIG", &["big"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "big", json!({}));
    let batch = [large_change(1, 1, 5_000), change("src", 2, 2)];
    let outcome = sink.deliver(&batch).await;
    let err = outcome[0].as_ref().unwrap_err();
    assert_eq!(err.class, ErrorClass::Fatal);
    assert!(
        err.message.contains("max_payload of 4096"),
        "{}",
        err.message
    );
    assert!(outcome[1].is_ok(), "{outcome:?}");
    assert_eq!(stored(&nats, "BIG").await.len(), 1);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn stream_max_msg_size_is_fatal() {
    let opts = StreamOpts {
        max_msg_size: 1_000,
        ..StreamOpts::default()
    };
    let nats = server_with_stream("SIZED", &["sized"], opts).await;
    let sink = sink(&nats.url(), "sized", json!({}));
    let batch = [large_change(1, 1, 2_000), change("src", 2, 2)];
    let outcome = sink.deliver(&batch).await;
    let err = outcome[0].as_ref().unwrap_err();
    assert_eq!(err.class, ErrorClass::Fatal, "{}", err.message);
    assert!(err.message.contains("10054"), "{}", err.message);
    assert!(outcome[1].is_ok(), "{outcome:?}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn discard_new_full_stream_is_retryable() {
    let opts = StreamOpts {
        max_msgs: 3,
        discard_new: true,
        ..StreamOpts::default()
    };
    let nats = server_with_stream("FULL", &["full"], opts).await;
    let sink = sink(&nats.url(), "full", json!({}));
    let batch: Vec<Change> = (1..=5).map(|i| change("src", i, i as i64)).collect();
    let outcome = sink.deliver(&batch).await;
    assert_all_ok(&outcome[..3]);
    for o in &outcome[3..] {
        let e = o.as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.contains("10077"), "{}", e.message);
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn no_stream_is_retryable() {
    let nats = NatsContainer::start().await;
    let sink = sink(&nats.url(), "late", json!({}));
    let batch = [change("src", 1, 1)];
    let outcome = sink.deliver(&batch).await;
    let e = outcome[0].as_ref().unwrap_err();
    assert_eq!(e.class, ErrorClass::Retryable);
    assert!(e.message.contains("no stream"), "{}", e.message);

    let c = connect(&nats.url()).await;
    create_stream(c.jetstream(), "LATE", &["late"], StreamOpts::default()).await;
    assert_all_ok(&sink.deliver(&batch).await);
    assert_eq!(stored(&nats, "LATE").await.len(), 1);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn expected_stream_mismatch_is_fatal() {
    let nats = server_with_stream("ACTUAL", &["mismatch"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "mismatch", json!({ "stream": "EXPECTED" }));
    let outcome = sink.deliver(&[change("src", 1, 1)]).await;
    let e = outcome[0].as_ref().unwrap_err();
    assert_eq!(e.class, ErrorClass::Fatal);
    assert!(e.message.contains("10060"), "{}", e.message);
    assert!(stored(&nats, "ACTUAL").await.is_empty());
}

/// Redeliver `batch` the way the worker's retry path would: only the changes that failed, in
/// order, until every one is `Ok`.
async fn redeliver_until_ok(sink: &NatsSink, batch: &[Change], mut outcome: BatchOutcome) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut pending: Vec<Change> = batch
        .iter()
        .zip(&outcome)
        .filter(|(_, o)| o.is_err())
        .map(|(c, _)| c.clone())
        .collect();
    while !pending.is_empty() {
        assert!(Instant::now() < deadline, "still failing: {outcome:?}");
        for o in &outcome {
            if let Err(e) = o {
                assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
            }
        }
        outcome = sink.deliver(&pending).await;
        pending = pending
            .into_iter()
            .zip(&outcome)
            .filter(|(_, o)| o.is_err())
            .map(|(c, _)| c)
            .collect();
        if !pending.is_empty() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// Review Focus 2: a server restart while acks are outstanding. Every change acked `Ok` is
/// stored; after redelivering the failed ones, each key's changes are stored once, in log order.
#[tokio::test]
#[ignore = "needs Docker"]
async fn restart_with_acks_outstanding_loses_nothing_acked() {
    let nats = server_with_stream("RESTART", &["restart.>"], StreamOpts::default()).await;
    let sink = Arc::new(sink(
        &nats.url(),
        "restart.{key}",
        json!({ "ack_timeout_ms": 2_000 }),
    ));
    // Connect before racing the restart.
    assert_all_ok(&sink.deliver(&[change("src", 1, 1_000)]).await);
    let batch: Vec<Change> = (0..5_000u64)
        .map(|i| change("src", i + 2, (i % 50) as i64))
        .collect();
    let delivering = {
        let (sink, batch) = (sink.clone(), batch.clone());
        tokio::spawn(async move { sink.deliver(&batch).await })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    nats.restart().await;
    let outcome = delivering.await.unwrap();
    assert_eq!(outcome.len(), batch.len());

    let messages = stored(&nats, "RESTART").await;
    let ids: std::collections::HashSet<&str> = messages
        .iter()
        .map(|m| m.header(HEADER_IDEMPOTENCY_KEY).unwrap())
        .collect();
    let ok = outcome.iter().filter(|o| o.is_ok()).count();
    for (c, o) in batch.iter().zip(&outcome) {
        if o.is_ok() {
            assert!(ids.contains(id(c).as_str()), "acked change missing");
        }
    }
    eprintln!(
        "restart race: {ok} of {} acked Ok in the first deliver",
        batch.len()
    );
    assert!(
        ok < batch.len(),
        "the restart did not interrupt the deliver"
    );

    redeliver_until_ok(&sink, &batch, outcome).await;
    let messages = stored(&nats, "RESTART").await;
    assert_eq!(messages.len(), batch.len() + 1, "each change stored once");
    let mut by_subject: HashMap<&str, Vec<&str>> = HashMap::new();
    for m in &messages {
        by_subject
            .entry(m.subject.as_str())
            .or_default()
            .push(m.header(HEADER_IDEMPOTENCY_KEY).unwrap());
    }
    for c in &batch[..50] {
        let subject = format!("restart.{}", key_token(c));
        let sent: Vec<String> = batch
            .iter()
            .filter(|o| o.group_key() == c.group_key())
            .map(id)
            .collect();
        // Each change once (duplicates were dropped by Nats-Msg-Id), in log order, so the key's
        // last stored change is its last change.
        assert_eq!(by_subject[subject.as_str()], sent, "{subject}");
        assert_eq!(
            by_subject[subject.as_str()].last().copied(),
            sent.last().map(String::as_str),
            "{subject}"
        );
    }
}

/// The stop-and-wait cost: one key's changes are published one round trip at a time.
#[tokio::test]
#[ignore = "needs Docker"]
async fn hot_key_batch_is_delivered_in_order() {
    let nats = server_with_stream("HOT", &["hot"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "hot", json!({}));
    let batch: Vec<Change> = (0..500u64).map(|i| change("src", i + 1, 7)).collect();
    let started = Instant::now();
    assert_all_ok(&sink.deliver(&batch).await);
    eprintln!("hot key: 500 changes of one key in {:?}", started.elapsed());
    let got: Vec<String> = stored(&nats, "HOT")
        .await
        .iter()
        .map(|m| m.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_owned())
        .collect();
    let sent: Vec<String> = batch.iter().map(id).collect();
    assert_eq!(got, sent);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn outage_is_retryable_then_recovers() {
    let nats = server_with_stream("OUTAGE", &["outage"], StreamOpts::default()).await;
    let sink = sink(&nats.url(), "outage", json!({ "ack_timeout_ms": 1_000 }));
    assert_all_ok(&sink.deliver(&[change("src", 1, 1)]).await);

    nats.stop().await;
    let batch: Vec<Change> = (2..=6).map(|i| change("src", i, i as i64)).collect();
    let started = Instant::now();
    let outcome = sink.deliver(&batch).await;
    let took = started.elapsed();
    assert!(took < Duration::from_millis(2_000), "took {took:?}");
    for o in &outcome {
        assert_eq!(
            o.as_ref().unwrap_err().class,
            ErrorClass::Retryable,
            "{o:?}"
        );
    }

    nats.start_again().await;
    redeliver_until_ok(&sink, &batch, outcome).await;
    let ids: Vec<String> = stored(&nats, "OUTAGE")
        .await
        .iter()
        .map(|m| m.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_owned())
        .collect();
    for c in &batch {
        assert_eq!(ids.iter().filter(|i| **i == id(c)).count(), 1, "{ids:?}");
    }
}

/// Review Focus 3: a redelivery within `duplicate_window` is deduplicated (and counted); one
/// after it is stored again.
#[tokio::test]
#[ignore = "needs Docker"]
async fn duplicate_within_window_is_deduped_after_is_stored() {
    let opts = StreamOpts {
        duplicate_window: Duration::from_secs(1),
        ..StreamOpts::default()
    };
    let nats = server_with_stream("DEDUP", &["dedup"], opts).await;
    let capture = MetricsCapture::new();
    let sink = sink_with_metrics(&nats.url(), "dedup", json!({}), &capture);
    let batch = [change("src", 1, 1)];
    assert_all_ok(&sink.deliver(&batch).await);
    assert_all_ok(&sink.deliver(&batch).await);
    assert_eq!(stored(&nats, "DEDUP").await.len(), 1);
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.nats.duplicates", &[("stream", "DEDUP")]),
        Some(1.0)
    );

    // Past the window the id is forgotten: the same change is stored again.
    let deadline = Instant::now() + Duration::from_secs(10);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    loop {
        assert_all_ok(&sink.deliver(&batch).await);
        if stored(&nats, "DEDUP").await.len() == 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "not stored again after the window"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn delivers_one(nats: &NatsContainer, auth: Json) {
    let c = sink(&nats.url(), "auth", json!({ "auth": auth }));
    assert_all_ok(&c.deliver(&[change("src", 1, 1)]).await);
}

/// A users server with stream `AUTH`; the admin user creates the stream.
async fn users_server(nkey_public: &str) -> NatsContainer {
    let nats = NatsContainer::start_with(NatsServerConfig::Users {
        user: "walle".into(),
        password: "s3cret".into(),
        nkey_public: nkey_public.into(),
    })
    .await;
    let client = async_nats::ConnectOptions::new()
        .user_and_password("walle".into(), "s3cret".into())
        .connect(nats.url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    create_stream(&js, "AUTH", &["auth"], StreamOpts::default()).await;
    nats
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn auth_user_password() {
    let key = nkeys::KeyPair::new_user();
    let nats = users_server(&key.public_key()).await;
    delivers_one(&nats, json!({ "user": "walle", "password": "s3cret" })).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn auth_nkey() {
    let key = nkeys::KeyPair::new_user();
    let nats = users_server(&key.public_key()).await;
    delivers_one(&nats, json!({ "nkey_seed": key.seed().unwrap() })).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn auth_token() {
    let nats = NatsContainer::start_with(NatsServerConfig::Token("t0ken".into())).await;
    let client = async_nats::ConnectOptions::with_token("t0ken".into())
        .connect(nats.url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    create_stream(&js, "AUTH", &["auth"], StreamOpts::default()).await;
    delivers_one(&nats, json!({ "token": "t0ken" })).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn auth_credentials_file() {
    let nats = NatsContainer::start_with(NatsServerConfig::Operator).await;
    let creds = nats.creds_file().unwrap();
    let client = async_nats::ConnectOptions::with_credentials_file(&creds)
        .await
        .unwrap()
        .connect(nats.url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    create_stream(&js, "AUTH", &["auth"], StreamOpts::default()).await;
    delivers_one(&nats, json!({ "credentials_file": creds })).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn wrong_password_is_retryable() {
    let key = nkeys::KeyPair::new_user();
    let nats = users_server(&key.public_key()).await;
    let sink = sink(
        &nats.url(),
        "auth",
        json!({ "auth": { "user": "walle", "password": "wrong" } }),
    );
    let outcome = sink.deliver(&sample_changes()).await;
    assert_eq!(outcome.len(), 4);
    for o in &outcome {
        let e = o.as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.contains("authorization"), "{}", e.message);
        assert!(!e.message.contains("wrong"), "{}", e.message);
    }
}

async fn tls_server(mtls: bool) -> NatsContainer {
    // The admin connection below is made before any sink installs the provider.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let nats = NatsContainer::start_with(NatsServerConfig::Tls {
        mtls,
        material: tls_material(),
    })
    .await;
    let files = nats.tls_files().unwrap();
    let mut options = async_nats::ConnectOptions::new()
        .require_tls(true)
        .add_root_certificates(files.ca.clone());
    if mtls {
        options = options.add_client_certificate(files.cert.clone(), files.key.clone());
    }
    let client = options.connect(nats.url()).await.unwrap();
    let js = async_nats::jetstream::new(client);
    create_stream(&js, "TLS", &["tls"], StreamOpts::default()).await;
    nats
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn tls_with_custom_ca() {
    let nats = tls_server(false).await;
    let files = nats.tls_files().unwrap();
    let sink = sink(
        &nats.url(),
        "tls",
        json!({ "tls": { "ca_file": files.ca } }),
    );
    assert_all_ok(&sink.deliver(&[change("src", 1, 1)]).await);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn mtls_client_certificate() {
    let nats = tls_server(true).await;
    let files = nats.tls_files().unwrap();
    let sink = sink(
        &nats.url(),
        "tls",
        json!({ "tls": { "ca_file": files.ca, "cert_file": files.cert, "key_file": files.key } }),
    );
    assert_all_ok(&sink.deliver(&[change("src", 1, 1)]).await);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn mtls_without_client_cert_is_retryable() {
    let nats = tls_server(true).await;
    let files = nats.tls_files().unwrap();
    let sink = sink(
        &nats.url(),
        "tls",
        json!({ "tls": { "ca_file": files.ca }, "connect_timeout_ms": 2_000 }),
    );
    let outcome = sink.deliver(&[change("src", 1, 1)]).await;
    let e = outcome[0].as_ref().unwrap_err();
    assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
}

/// A user allowed to publish only `ok.>` (plus the JetStream API and inboxes), and an admin.
const PERMISSIONS: &str = r#"
authorization {
  users: [
    {user: "admin", password: "admin"}
    {user: "limited", password: "limited", permissions: {
      publish: {allow: ["ok.>", "$JS.API.>"]}
      subscribe: {allow: ["_INBOX.>"]}
    }}
  ]
}
"#;

#[tokio::test]
#[ignore = "needs Docker"]
async fn permission_violation_is_retryable() {
    let nats = NatsContainer::start_with(NatsServerConfig::Custom(PERMISSIONS.into())).await;
    let admin = async_nats::ConnectOptions::new()
        .user_and_password("admin".into(), "admin".into())
        .connect(nats.url())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(admin);
    create_stream(&js, "PERM", &["ok.>", "no.>"], StreamOpts::default()).await;

    let capture = MetricsCapture::new();
    let sink = sink_with_metrics(
        &nats.url(),
        "no.x",
        json!({
            "auth": { "user": "limited", "password": "limited" },
            "ack_timeout_ms": 1_000,
        }),
        &capture,
    );
    let started = Instant::now();
    let outcome = sink.deliver(&[change("src", 1, 1)]).await;
    let took = started.elapsed();
    assert!(took < Duration::from_millis(2_000), "took {took:?}");
    let e = outcome[0].as_ref().unwrap_err();
    assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);

    // The violation arrives as a server error event, counted.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let snapshot = capture.collect().await;
        if snapshot.counter("walle.nats.connection.events", &[("event", "server_error")])
            >= Some(1.0)
        {
            break;
        }
        assert!(Instant::now() < deadline, "no server_error event recorded");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn traceparent_header_inside_sampled_span() {
    use tracing::Instrument as _;

    let nats = server_with_stream("TRACED", &["traced", "plain"], StreamOpts::default()).await;
    let capture = walle_telemetry::testing::TraceCapture::new(1.0);
    let _guard = tracing::subscriber::set_default(capture.subscriber());

    let trace = "0af7651916cd43dd8448eb211c80319c";
    let traceparent = format!("00-{trace}-b7ad6b7169203331-01");
    let span = walle_telemetry::trace::deliver_span(&[&traceparent]);
    let traced = sink(&nats.url(), "traced", json!({}));
    let batch = [change("src", 1, 1)];
    assert_all_ok(&traced.deliver(&batch).instrument(span).await);

    let messages = stored(&nats, "TRACED").await;
    assert_eq!(messages.len(), 1);
    let header = messages[0]
        .header(HEADER_TRACEPARENT)
        .expect("traceparent")
        .to_owned();
    // The delivery span continues the change's trace with a span of its own.
    let parts: Vec<&str> = header.split('-').collect();
    assert_eq!(parts.len(), 4, "{header}");
    assert_eq!(
        (parts[0], parts[1], parts[3]),
        ("00", trace, "01"),
        "{header}"
    );
    assert!(
        parts[2].len() == 16 && parts[2].bytes().all(|b| b.is_ascii_hexdigit()),
        "{header}"
    );
    assert_ne!(parts[2], "b7ad6b7169203331", "{header}");

    // Outside any sampled span, no header.
    let plain = sink(&nats.url(), "plain", json!({}));
    assert_all_ok(&plain.deliver(&[change("src", 2, 2)]).await);
    let messages = stored(&nats, "TRACED").await;
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[1].subject, "plain");
    assert_eq!(messages[1].header(HEADER_TRACEPARENT), None);
}
