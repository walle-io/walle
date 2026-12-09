//! `KafkaSink` against a real broker (Docker). Run with `cargo test -p walle-sink-kafka --
//! --ignored`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};
use walle_core::payload::{ChangeV1, hex};
use walle_core::sink::{AlwaysValid, Delivery, ErrorClass, Sink, SinkFactory};
use walle_core::{Change, Row, Value};
use walle_sink_kafka::testing::{Received, create_topic, read_topic, read_topic_to_end};
use walle_sink_kafka::{
    HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_ORIGIN, HEADER_PAYLOAD_VERSION,
    HEADER_SCHEMA_VERSION, HEADER_SOURCE, HEADER_TRACEPARENT, KafkaConfig, KafkaSink,
    KafkaSinkFactory,
};
use walle_testkit::change;
use walle_testkit::kafka::KafkaContainer;
use walle_testkit::sink_conformance::{run_all, sample_changes};

const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// A sink for `bootstrap` and `topic`, with extra config fields merged in.
fn sink(bootstrap: &str, topic: &str, extra: Json) -> KafkaSink {
    let mut config = json!({ "brokers": bootstrap, "topic": topic });
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        config[k] = v;
    }
    KafkaSink::new(KafkaConfig::from_value(config).unwrap()).unwrap()
}

async fn container_with_topic(topic: &str) -> KafkaContainer {
    let kafka = KafkaContainer::start().await;
    create_topic(&kafka.bootstrap(), topic, 4).await;
    kafka
}

fn idempotency_hex(c: &Change) -> Vec<u8> {
    hex(&c.idempotency_key()).into_bytes()
}

/// Records grouped by Kafka key, each group in offset order.
fn by_key(records: &[Received]) -> HashMap<Vec<u8>, Vec<&Received>> {
    let mut groups: HashMap<Vec<u8>, Vec<&Received>> = HashMap::new();
    for r in records {
        groups.entry(r.key.clone()).or_default().push(r);
    }
    for g in groups.values_mut() {
        g.sort_by_key(|r| (r.partition, r.offset));
    }
    groups
}

fn assert_all_ok(outcome: &[Result<(), walle_core::sink::SinkError>]) {
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn conformance() {
    let kafka = container_with_topic("conf").await;
    let sink = sink(&kafka.bootstrap(), "conf", json!({}));
    run_all(&sink, KafkaSinkFactory.capabilities(), sample_changes()).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn per_key_order_on_one_partition() {
    let kafka = container_with_topic("order").await;
    let sink = sink(&kafka.bootstrap(), "order", json!({}));
    let batch: Vec<Change> = (0..200u64)
        .map(|i| change("src", i + 1, (i % 10) as i64))
        .collect();
    assert_all_ok(&sink.deliver(&batch).await);

    let records = read_topic(&kafka.bootstrap(), "order", 200, READ_TIMEOUT).await;
    assert_eq!(records.len(), 200);
    let groups = by_key(&records);
    assert_eq!(groups.len(), 10);
    for (key, group) in &groups {
        let partitions: Vec<i32> = group.iter().map(|r| r.partition).collect();
        assert!(
            partitions.windows(2).all(|w| w[0] == w[1]),
            "key {key:?} on partitions {partitions:?}"
        );
        let sent: Vec<Vec<u8>> = batch
            .iter()
            .filter(|c| c.group_key().as_ref() == key.as_slice())
            .map(idempotency_hex)
            .collect();
        let got: Vec<Vec<u8>> = group
            .iter()
            .map(|r| r.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_vec())
            .collect();
        assert_eq!(got, sent, "send order of key {key:?}");
    }
}

/// `read_topic_to_end` returns every record, from every partition (one of them empty), and
/// returns once each partition is read to its end, not when its timeout ends.
#[tokio::test]
#[ignore = "needs Docker"]
async fn read_topic_to_end_reads_every_partition() {
    let kafka = KafkaContainer::start().await;
    create_topic(&kafka.bootstrap(), "whole", 8).await;
    let sink = sink(&kafka.bootstrap(), "whole", json!({}));
    // Keys 0..6 on at most 7 partitions, so at least one of the 8 stays empty.
    let batch: Vec<Change> = (0..300u64)
        .map(|i| change("src", i + 1, (i % 7) as i64))
        .collect();
    assert_all_ok(&sink.deliver(&batch).await);

    let started = Instant::now();
    let records = read_topic_to_end(&kafka.bootstrap(), "whole", READ_TIMEOUT).await;
    assert_eq!(records.len(), batch.len());
    assert!(
        started.elapsed() < READ_TIMEOUT / 2,
        "read for {:?}: it waited for its timeout",
        started.elapsed()
    );
    let mut got: Vec<Vec<u8>> = records
        .iter()
        .map(|r| r.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_vec())
        .collect();
    let mut sent: Vec<Vec<u8>> = batch.iter().map(idempotency_hex).collect();
    got.sort();
    sent.sort();
    assert_eq!(got, sent);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn record_shape() {
    let kafka = container_with_topic("shape").await;
    let sink = sink(&kafka.bootstrap(), "shape", json!({}));
    let batch = sample_changes();
    assert_all_ok(&sink.deliver(&batch).await);

    let records = read_topic(&kafka.bootstrap(), "shape", batch.len(), READ_TIMEOUT).await;
    assert_eq!(records.len(), batch.len());
    for c in &batch {
        let idem = idempotency_hex(c);
        let r = records
            .iter()
            .find(|r| r.header(HEADER_IDEMPOTENCY_KEY) == Some(idem.as_slice()))
            .expect("record of the change");
        assert_eq!(r.key, c.group_key().to_vec());
        assert_eq!(r.value, serde_json::to_value(ChangeV1::new(c)).unwrap());
        let op = serde_json::to_value(c.op).unwrap();
        let expected: Vec<(String, Vec<u8>)> = [
            (HEADER_IDEMPOTENCY_KEY, idem.clone()),
            (HEADER_SCHEMA_VERSION, b"1".to_vec()),
            (HEADER_OP, op.as_str().unwrap().as_bytes().to_vec()),
            (HEADER_ORIGIN, b"stream".to_vec()),
            (HEADER_SOURCE, b"src".to_vec()),
            (HEADER_PAYLOAD_VERSION, b"1".to_vec()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        assert_eq!(r.headers, expected);
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn fenced_record_shape_carries_pipeline_partition_epoch_and_offset() {
    let kafka = container_with_topic("fenced-shape").await;
    let sink = sink(&kafka.bootstrap(), "fenced-shape", json!({}));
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

    let records = read_topic(
        &kafka.bootstrap(),
        "fenced-shape",
        batch.len(),
        READ_TIMEOUT,
    )
    .await;
    assert_eq!(records.len(), batch.len());
    for (c, offset) in batch.iter().zip(&offsets) {
        let idem = idempotency_hex(c);
        let r = records
            .iter()
            .find(|r| r.header(HEADER_IDEMPOTENCY_KEY) == Some(idem.as_slice()))
            .expect("record of the change");
        assert_eq!(
            r.value,
            serde_json::to_value(ChangeV1::with_offset(c, Some(*offset))).unwrap()
        );
        assert_eq!(r.header("walle-pipeline"), Some(b"p".as_slice()));
        assert_eq!(r.header("walle-partition"), Some(b"2".as_slice()));
        assert_eq!(r.header("walle-epoch"), Some(b"7".as_slice()));
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn template_routes_per_table() {
    let kafka = KafkaContainer::start().await;
    let sink = sink(&kafka.bootstrap(), "t5.{table}", json!({}));
    let mut a = change("src", 1, 1);
    a.table = "a".into();
    let mut b = change("src", 2, 2);
    b.table = "b".into();
    // Both topics are auto-created by the first record.
    assert_all_ok(&sink.deliver(&[a.clone(), b.clone()]).await);

    for (topic, c) in [("t5.a", &a), ("t5.b", &b)] {
        let records = read_topic(&kafka.bootstrap(), topic, 1, READ_TIMEOUT).await;
        assert_eq!(records.len(), 1, "{topic}");
        assert_eq!(
            records[0].header(HEADER_IDEMPOTENCY_KEY),
            Some(idempotency_hex(c).as_slice())
        );
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn route_topic_per_change() {
    use std::sync::Arc;
    use walle_core::{Route, RouteValue};
    let kafka = KafkaContainer::start().await;
    let sink = sink(&kafka.bootstrap(), "r6.default", json!({}));
    let routed = |topic: &str, seq: i64| {
        let mut c = change("src", seq as u64, seq);
        c.route = Some(Arc::new(Route(
            [
                ("topic".to_owned(), RouteValue::Text(topic.to_owned())),
                (
                    "headers".to_owned(),
                    RouteValue::Map([("x-route".to_owned(), topic.to_owned())].into()),
                ),
            ]
            .into(),
        )));
        c
    };
    let (a, b) = (routed("r6.a", 1), routed("r6.b", 2));
    assert_all_ok(&sink.deliver(&[a.clone(), b.clone()]).await);

    for (topic, c) in [("r6.a", &a), ("r6.b", &b)] {
        let records = read_topic(&kafka.bootstrap(), topic, 1, READ_TIMEOUT).await;
        assert_eq!(records.len(), 1, "{topic}");
        assert_eq!(
            records[0].header(HEADER_IDEMPOTENCY_KEY),
            Some(idempotency_hex(c).as_slice())
        );
        assert_eq!(records[0].header("x-route"), Some(topic.as_bytes()));
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn illegal_topic_change_fails_alone() {
    let kafka = container_with_topic("cdc.a").await;
    let sink = sink(&kafka.bootstrap(), "cdc.{table}", json!({}));
    let mut k1 = change("src", 1, 1);
    k1.table = "a".into();
    let mut bad = change("src", 2, 2);
    bad.table = "my table".into();
    let mut k3 = change("src", 3, 3);
    k3.table = "a".into();

    let outcome = sink.deliver(&[k1, bad, k3]).await;
    assert!(outcome[0].is_ok(), "{outcome:?}");
    let err = outcome[1].as_ref().unwrap_err();
    assert_eq!(err.class, ErrorClass::Fatal);
    assert!(err.message.contains("cdc.my table"), "{}", err.message);
    assert!(outcome[2].is_ok(), "{outcome:?}");
}

/// Pins the client-side path: librdkafka rejects the oversized record at enqueue, before anything is
/// sent. The delivery-report path (a record failing after it was enqueued) is pinned by
/// `later_change_of_a_timed_out_key_is_not_written`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn enqueue_rejected_change_makes_later_change_of_key_retryable() {
    let kafka = container_with_topic("big").await;
    let sink = sink(
        &kafka.bootstrap(),
        "big",
        json!({ "message_max_bytes": 1000 }),
    );
    let small = |lsn, key| change("src", lsn, key);
    let mut large = change("src", 2, 1);
    large.after = Some(Row(vec![Value::Int(1), Value::Text("x".repeat(2000))]));

    let batch = [small(1, 1), large, small(3, 1), small(4, 2)];
    let outcome = sink.deliver(&batch).await;
    assert!(outcome[0].is_ok(), "{outcome:?}");
    assert_eq!(outcome[1].as_ref().unwrap_err().class, ErrorClass::Fatal);
    let later = outcome[2].as_ref().unwrap_err();
    assert_eq!(later.class, ErrorClass::Retryable);
    assert!(
        later.message.contains("earlier change of its key"),
        "{}",
        later.message
    );
    assert!(outcome[3].is_ok(), "{outcome:?}");

    // The large change failed at enqueue, so the later change of its key was never sent.
    let records = read_topic(&kafka.bootstrap(), "big", 3, Duration::from_secs(5)).await;
    let got: Vec<&[u8]> = records
        .iter()
        .map(|r| r.header(HEADER_IDEMPOTENCY_KEY).unwrap())
        .collect();
    let expected = [idempotency_hex(&batch[0]), idempotency_hex(&batch[3])];
    assert_eq!(got.len(), 2, "{records:?}");
    for e in &expected {
        assert!(got.contains(&e.as_slice()), "{records:?}");
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn batch_larger_than_local_queue_is_delivered() {
    let kafka = container_with_topic("queue").await;
    let sink = sink(
        &kafka.bootstrap(),
        "queue",
        json!({ "queue_max_messages": 10 }),
    );
    // One key: one partition, so offset order is send order.
    let batch: Vec<Change> = (0..500u64).map(|i| change("src", i + 1, 7)).collect();
    assert_all_ok(&sink.deliver(&batch).await);

    let mut records = read_topic(&kafka.bootstrap(), "queue", 500, READ_TIMEOUT).await;
    assert_eq!(records.len(), 500);
    records.sort_by_key(|r| r.offset);
    let got: Vec<Vec<u8>> = records
        .iter()
        .map(|r| r.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_vec())
        .collect();
    let sent: Vec<Vec<u8>> = batch.iter().map(idempotency_hex).collect();
    assert_eq!(got, sent);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn every_codec_round_trips() {
    let kafka = KafkaContainer::start().await;
    let batch = sample_changes();
    for codec in ["none", "gzip", "snappy", "lz4", "zstd"] {
        let topic = format!("codec-{codec}");
        create_topic(&kafka.bootstrap(), &topic, 4).await;
        let sink = sink(&kafka.bootstrap(), &topic, json!({ "compression": codec }));
        assert_all_ok(&sink.deliver(&batch).await);
        let records = read_topic(&kafka.bootstrap(), &topic, batch.len(), READ_TIMEOUT).await;
        assert_eq!(records.len(), batch.len(), "{codec}");
        for c in &batch {
            let value = serde_json::to_value(ChangeV1::new(c)).unwrap();
            assert!(records.iter().any(|r| r.value == value), "{codec}: {c:?}");
        }
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn sasl_plain_authenticates() {
    let kafka = KafkaContainer::start_sasl_plain("walle", "s3cret").await;
    let with_password = |password: &str, timeout_ms: u64| {
        sink(
            &kafka.bootstrap(),
            "sasl",
            json!({
                "message_timeout_ms": timeout_ms,
                "security": {
                    "protocol": "sasl_plaintext",
                    "sasl": { "mechanism": "plain", "username": "walle", "password": password }
                }
            }),
        )
    };
    // The topic is auto-created by the first record.
    assert_all_ok(
        &with_password("s3cret", 30_000)
            .deliver(&sample_changes())
            .await,
    );

    let outcome = with_password("wrong", 3000)
        .deliver(&sample_changes())
        .await;
    assert_eq!(outcome.len(), 4);
    assert!(outcome.iter().all(Result::is_err), "{outcome:?}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn traceparent_header_inside_sampled_span() {
    use tracing::Instrument as _;

    let kafka = container_with_topic("traced").await;
    create_topic(&kafka.bootstrap(), "plain", 4).await;
    let capture = walle_telemetry::testing::TraceCapture::new(1.0);
    let _guard = tracing::subscriber::set_default(capture.subscriber());

    let trace = "0af7651916cd43dd8448eb211c80319c";
    let traceparent = format!("00-{trace}-b7ad6b7169203331-01");
    let span = walle_telemetry::trace::deliver_span(&[&traceparent]);
    let traced = sink(&kafka.bootstrap(), "traced", json!({}));
    let batch = [change("src", 1, 1)];
    assert_all_ok(&traced.deliver(&batch).instrument(span).await);

    let records = read_topic(&kafka.bootstrap(), "traced", 1, READ_TIMEOUT).await;
    assert_eq!(records.len(), 1);
    let header = std::str::from_utf8(records[0].header(HEADER_TRACEPARENT).expect("traceparent"))
        .unwrap()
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
    let plain = sink(&kafka.bootstrap(), "plain", json!({}));
    assert_all_ok(&plain.deliver(&batch).await);
    let records = read_topic(&kafka.bootstrap(), "plain", 1, READ_TIMEOUT).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].header(HEADER_TRACEPARENT), None);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn delivers_again_after_broker_restart() {
    let kafka = container_with_topic("restart").await;
    let sink = sink(&kafka.bootstrap(), "restart", json!({}));
    assert_all_ok(&sink.deliver(&[change("src", 1, 1)]).await);
    kafka.restart().await;
    // Same address; the producer reconnects on its own.
    assert_all_ok(&sink.deliver(&[change("src", 2, 1)]).await);
    let records = read_topic(&kafka.bootstrap(), "restart", 2, READ_TIMEOUT).await;
    assert_eq!(records.len(), 2);
}

/// Run `script` with `bash -c` in the container that publishes `kafka`'s port.
fn exec_in(kafka: &KafkaContainer, script: &str) {
    let port = kafka.bootstrap().rsplit(':').next().unwrap().to_owned();
    let ps = std::process::Command::new("docker")
        .args(["ps", "-q", "--filter", &format!("publish={port}")])
        .output()
        .expect("docker ps");
    let id = String::from_utf8_lossy(&ps.stdout).trim().to_owned();
    assert!(
        !id.is_empty() && !id.contains('\n'),
        "container for port {port}: {id:?}"
    );
    let out = std::process::Command::new("docker")
        .args(["exec", &id, "bash", "-c", script])
        .output()
        .expect("docker exec");
    assert!(
        out.status.success(),
        "{script:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn restart_reports_a_broker_that_cannot_start() {
    use futures::FutureExt;
    let kafka = KafkaContainer::start().await;
    kafka.stop().await;
    // The image's setup step rewrites this file on every launch; read-only, it fails with
    // "error while preparing configs" and the launch exits non-zero.
    exec_in(
        &kafka,
        "echo broken > /opt/kafka/config/server.properties \
         && chmod 0444 /opt/kafka/config/server.properties",
    );
    let started = Instant::now();
    let outcome = std::panic::AssertUnwindSafe(kafka.restart())
        .catch_unwind()
        .await;
    let elapsed = started.elapsed();
    let payload = outcome.expect_err("restart of a broker that cannot start returned");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default();
    assert!(
        elapsed < Duration::from_secs(20),
        "restart panicked after {elapsed:?}: {message}"
    );
    assert!(message.contains("broker exited"), "{message}");
    assert!(
        message.contains("error while preparing configs"),
        "no broker output in: {message}"
    );
}

/// A restart whose launch blocks without exiting: the shape of CI run 48264046988, where the
/// image's setup step hung after "===> Launching ...". Here a FIFO in place of the config file the
/// setup step rewrites blocks that write. The wait fails at the ready timeout, and its panic names
/// the stuck step and what it is blocked on, not only the last log line.
#[tokio::test]
#[ignore = "needs Docker"]
async fn restart_reports_a_broker_whose_launch_hangs() {
    use futures::FutureExt;
    let kafka = KafkaContainer::start().await;
    kafka.stop().await;
    exec_in(
        &kafka,
        "rm -f /opt/kafka/config/server.properties \
         && mkfifo /opt/kafka/config/server.properties",
    );
    let outcome = std::panic::AssertUnwindSafe(kafka.restart())
        .catch_unwind()
        .await;
    let payload = outcome.expect_err("restart of a broker whose launch hangs returned");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default();
    assert!(message.contains("never answered within"), "{message}");
    let setup = message
        .lines()
        .find(|line| line.starts_with("pid=") && line.contains("KafkaDockerWrapper setup"))
        .unwrap_or_else(|| panic!("no setup process in: {message}"));
    // Blocked opening the FIFO for writing: no reader ever comes.
    assert!(setup.contains("wait_for_partner"), "{setup}");
    assert!(message.contains("--- host load:"), "{message}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn start_reports_a_broker_that_cannot_start() {
    use futures::FutureExt;
    let started = Instant::now();
    // The broker rejects the value at launch ("Invalid value notanumber for configuration
    // log.retention.ms") and exits; the supervisor relaunches it.
    let outcome = std::panic::AssertUnwindSafe(KafkaContainer::start_with_env(&[(
        "KAFKA_LOG_RETENTION_MS",
        "notanumber",
    )]))
    .catch_unwind()
    .await;
    let elapsed = started.elapsed();
    let payload = match outcome {
        Ok(_) => panic!("start of a broker that cannot start returned"),
        Err(payload) => payload,
    };
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default();
    assert!(
        elapsed < Duration::from_secs(30),
        "start panicked after {elapsed:?}: {message}"
    );
    assert!(message.contains("broker exited"), "{message}");
    assert!(message.contains("exit 1"), "no exit status in: {message}");
    assert!(
        message.contains("--- waited"),
        "no time waited in: {message}"
    );
    assert!(
        message.contains("Invalid value notanumber"),
        "no broker output in: {message}"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn broker_outage_is_retryable_then_recovers() {
    let kafka = container_with_topic("outage").await;
    let sink = sink(
        &kafka.bootstrap(),
        "outage",
        json!({ "message_timeout_ms": 2000 }),
    );
    let first = change("src", 1, 100);
    assert_all_ok(&sink.deliver(std::slice::from_ref(&first)).await);

    kafka.stop().await;
    // Four keys, five changes each.
    let batch: Vec<Change> = (0..20u64)
        .map(|i| change("src", i + 2, (i % 4) as i64))
        .collect();
    let started = Instant::now();
    let outcome = sink.deliver(&batch).await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "deliver took {elapsed:?} with message_timeout_ms 2000"
    );
    assert_eq!(outcome.len(), 20);
    for o in &outcome {
        assert_eq!(
            o.as_ref().unwrap_err().class,
            ErrorClass::Retryable,
            "{outcome:?}"
        );
    }

    kafka.restart().await;
    // Redeliver the same changes, as the worker would, until all are taken.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut attempts = 0;
    loop {
        attempts += 1;
        let outcome = sink.deliver(&batch).await;
        if outcome.iter().all(Result::is_ok) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "not delivered after {attempts} attempts: {outcome:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Read everything (earlier partial attempts may have left duplicates).
    let records = read_topic(
        &kafka.bootstrap(),
        "outage",
        usize::MAX,
        Duration::from_secs(5),
    )
    .await;
    let groups = by_key(&records);
    let first_key = first.group_key().to_vec();
    assert_eq!(groups[&first_key].len(), 1, "{records:?}");
    // The last, fully successful attempt follows every earlier record of its keys, so each key's
    // last five records are that key's changes in send order.
    for k in 0..4i64 {
        let key = change("src", 0, k).group_key().to_vec();
        let sent: Vec<Vec<u8>> = batch
            .iter()
            .filter(|c| c.group_key().as_ref() == key.as_slice())
            .map(idempotency_hex)
            .collect();
        let got: Vec<Vec<u8>> = groups[&key]
            .iter()
            .map(|r| r.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_vec())
            .collect();
        assert!(got.len() >= sent.len(), "key {k}: {got:?}");
        assert_eq!(got[got.len() - sent.len()..], sent[..], "key {k}");
    }
    eprintln!(
        "outage: failed deliver took {elapsed:?}; {attempts} attempt(s) after restart; {} records",
        records.len()
    );
}

/// A change whose delivery failed is never followed in Kafka by a later change of its key from
/// the same batch: the worker redelivers the key from the failed change, so a later change
/// already written would put an older change after a newer one. librdkafka does not prevent it:
/// a queued record that hits `message.timeout.ms` leaves a gap, and the records queued behind it
/// are still written when the broker comes back ("Message timeout considerations" in its
/// INTRODUCTION.md). Here the second change reaches the queue only after the first timed out
/// (a one-record queue), and the broker is back before the second times out.
#[tokio::test]
#[ignore = "needs Docker"]
async fn later_change_of_a_timed_out_key_is_not_written() {
    const TIMEOUT: Duration = Duration::from_secs(8);
    let kafka = container_with_topic("gap").await;
    let sink = sink(
        &kafka.bootstrap(),
        "gap",
        json!({ "message_timeout_ms": TIMEOUT.as_millis() as u64, "queue_max_messages": 1 }),
    );
    kafka.stop().await;
    let batch = [change("src", 1, 7), change("src", 2, 7)];

    // The first change times out at TIMEOUT; the broker is back well before 2 * TIMEOUT.
    let restart = async {
        tokio::time::sleep(TIMEOUT + Duration::from_millis(500)).await;
        kafka.restart().await;
    };
    let (outcome, ()) = tokio::join!(sink.deliver(&batch), restart);
    for o in &outcome {
        assert_eq!(
            o.as_ref().unwrap_err().class,
            ErrorClass::Retryable,
            "{outcome:?}"
        );
    }

    let records = read_topic(
        &kafka.bootstrap(),
        "gap",
        usize::MAX,
        Duration::from_secs(5),
    )
    .await;
    let mut records: Vec<&Received> = records.iter().collect();
    records.sort_by_key(|r| r.offset);
    let got: Vec<Vec<u8>> = records
        .iter()
        .map(|r| r.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_vec())
        .collect();
    let sent: Vec<Vec<u8>> = batch.iter().map(idempotency_hex).collect();
    assert!(
        sent.starts_with(&got),
        "Kafka holds {} record(s) that are not a prefix of the batch: a later change of the key \
         was written after the earlier one failed",
        got.len()
    );
}

/// Topics (other than internal ones) the broker at `bootstrap` knows.
async fn topic_names(bootstrap: &str) -> Vec<String> {
    use rdkafka::consumer::{BaseConsumer, Consumer as _};
    let bootstrap = bootstrap.to_owned();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = rdkafka::ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .create()
            .expect("kafka consumer");
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(10))
            .expect("kafka metadata");
        let mut names: Vec<String> = metadata
            .topics()
            .iter()
            .map(|t| t.name().to_owned())
            .filter(|n| !n.starts_with("__"))
            .collect();
        names.sort();
        names
    })
    .await
    .expect("metadata task")
}

/// Deliver `change` until it is taken (the producer reconnects after a restart).
async fn deliver_until_ok(sink: &KafkaSink, change: &Change) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let outcome = sink.deliver(std::slice::from_ref(change)).await;
        if outcome.iter().all(Result::is_ok) {
            return;
        }
        assert!(Instant::now() < deadline, "not delivered: {outcome:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Two brokers, each down while the other restarts (as when restart tests run in parallel), keep
/// their container IPs, and each producer keeps writing to its own broker. Stopping the
/// containers instead let the second one to start take the first one's freed IP, and Docker
/// Desktop then routed reconnecting producers to the other broker, which auto-created the topic
/// and acknowledged the records.
#[tokio::test]
#[ignore = "needs Docker"]
async fn overlapping_restarts_keep_each_producer_on_its_broker() {
    let (a, b) = tokio::join!(container_with_topic("on_a"), container_with_topic("on_b"));
    let sink_a = sink(&a.bootstrap(), "on_a", json!({}));
    let sink_b = sink(&b.bootstrap(), "on_b", json!({}));
    let (a1, a2) = (change("src", 1, 1), change("src", 2, 1));
    let (b1, b2) = (change("src", 11, 1), change("src", 12, 1));
    assert_all_ok(&sink_a.deliver(std::slice::from_ref(&a1)).await);
    assert_all_ok(&sink_b.deliver(std::slice::from_ref(&b1)).await);
    let (ip_a, ip_b) = (a.container_ip().await, b.container_ip().await);

    // Each order once: whichever broker had the lower IP would take the other's.
    a.stop().await;
    b.restart().await;
    a.restart().await;
    b.stop().await;
    a.restart().await;
    b.restart().await;
    assert_eq!(
        (a.container_ip().await, b.container_ip().await),
        (ip_a, ip_b),
        "container IPs changed across restarts"
    );

    deliver_until_ok(&sink_a, &a2).await;
    deliver_until_ok(&sink_b, &b2).await;
    for (kafka, topic, sent) in [(&a, "on_a", [&a1, &a2]), (&b, "on_b", [&b1, &b2])] {
        assert_eq!(topic_names(&kafka.bootstrap()).await, [topic]);
        let records = read_topic(&kafka.bootstrap(), topic, 2, READ_TIMEOUT).await;
        let mut got: Vec<Vec<u8>> = records
            .iter()
            .map(|r| r.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_vec())
            .collect();
        got.sort();
        let mut want: Vec<Vec<u8>> = sent.iter().map(|c| idempotency_hex(c)).collect();
        want.sort();
        assert_eq!(got, want, "records of {topic}");
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn unknown_topic_without_auto_create_is_retryable() {
    let kafka =
        KafkaContainer::start_with_env(&[("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")]).await;
    let sink = sink(
        &kafka.bootstrap(),
        "missing",
        json!({ "message_timeout_ms": 5000 }),
    );
    let outcome = sink.deliver(&[change("src", 1, 1)]).await;
    assert_eq!(outcome.len(), 1);
    assert_eq!(
        outcome[0].as_ref().unwrap_err().class,
        ErrorClass::Retryable,
        "{outcome:?}"
    );

    create_topic(&kafka.bootstrap(), "missing", 4).await;
    let later = change("src", 2, 1);
    assert_all_ok(&sink.deliver(std::slice::from_ref(&later)).await);
    let records = read_topic(&kafka.bootstrap(), "missing", 2, Duration::from_secs(5)).await;
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(
        records[0].header(HEADER_IDEMPOTENCY_KEY),
        Some(idempotency_hex(&later).as_slice())
    );
}
