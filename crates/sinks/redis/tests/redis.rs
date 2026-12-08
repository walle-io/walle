//! `RedisSink` against a real server (Docker; Valkey by default, `WALLE_TEST_REDIS` picks
//! another image tag). Run with `cargo test -p walle-sink-redis -- --ignored`. One container per
//! test.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde_json::{Value as Json, json};
use walle_core::payload::{
    ChangeV1, HEADER_EPOCH, HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_ORIGIN, HEADER_PARTITION,
    HEADER_PAYLOAD_VERSION, HEADER_PIPELINE, HEADER_SCHEMA_VERSION, HEADER_SOURCE,
    HEADER_TRACEPARENT, hex,
};
use walle_core::sink::waves::FENCE_LOST_NOT_SENT;
use walle_core::sink::{
    AlwaysValid, Delivery, DeliveryFence, EARLIER_KEY_FAILED, ErrorClass, Sink, SinkError,
    SinkFactory,
};
use walle_core::{Change, Route, RouteValue, Row, Value};
use walle_sink_redis::testing::{Entry, read_stream, read_stream_tls};
use walle_sink_redis::{RedisConfig, RedisSink, RedisSinkFactory};
use walle_testkit::change;
use walle_testkit::redis::{RedisContainer, RedisServerConfig, command};
use walle_testkit::sink_conformance::{run_all, sample_changes};

/// A sink for `url` and `stream`, with extra config fields merged in.
fn sink(url: &str, stream: &str, extra: Json) -> RedisSink {
    let mut config = json!({ "url": url, "stream": stream });
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        config[k] = v;
    }
    RedisSink::new(RedisConfig::from_value(config).unwrap()).unwrap()
}

fn id(c: &Change) -> String {
    hex(&c.idempotency_key())
}

fn field<'a>(e: &'a Entry, name: &str) -> Option<&'a Bytes> {
    e.1.iter().find(|(n, _)| n == name).map(|(_, v)| v)
}

fn id_of(e: &Entry) -> String {
    String::from_utf8(field(e, HEADER_IDEMPOTENCY_KEY).expect("id field").to_vec()).unwrap()
}

fn assert_all_ok(outcome: &[Result<(), SinkError>]) {
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
}

/// The change of `key` at `lsn` in `table`.
fn change_in(table: &str, lsn: u64, key: i64) -> Change {
    let mut c = change("src", lsn, key);
    c.table = table.into();
    c
}

fn routed(c: &mut Change, stream: Option<&str>, fields: &[(&str, &str)]) {
    let mut route = BTreeMap::new();
    if let Some(s) = stream {
        route.insert("stream".to_owned(), RouteValue::Text(s.to_owned()));
    }
    if !fields.is_empty() {
        route.insert(
            "fields".to_owned(),
            RouteValue::Map(
                fields
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
            ),
        );
    }
    c.route = Some(Arc::new(Route(route)));
}

/// The batch indexes of `entries` (by idempotency key), in stream order.
fn indexes(entries: &[Entry], batch: &[Change]) -> Vec<usize> {
    let by_id: HashMap<String, usize> = batch.iter().enumerate().map(|(i, c)| (id(c), i)).collect();
    entries.iter().map(|e| by_id[&id_of(e)]).collect()
}

/// For each key of `batch`, the indexes of its changes in `stored` (first occurrence of each, so
/// a duplicate does not count twice) are in batch order.
fn assert_per_key_order(stored: &[usize], batch: &[Change]) {
    let mut seen = std::collections::HashSet::new();
    let mut last: HashMap<bytes::Bytes, usize> = HashMap::new();
    for &i in stored {
        if !seen.insert(i) {
            continue;
        }
        let key = batch[i].group_key();
        if let Some(&prev) = last.get(&key) {
            assert!(prev < i, "change {i} stored after {prev} of the same key");
        }
        last.insert(key, i);
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn conformance() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "conf:{table}", json!({}));
    run_all(&sink, RedisSinkFactory.capabilities(), sample_changes()).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn record_shape() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "walle:{source}:{schema}:{table}", json!({}));
    let c = change("src", 7, 1);
    let delivery = Delivery {
        pipeline: "p1",
        partition: 3,
        epoch: 9,
        offsets: &[42],
        fence: &AlwaysValid,
    };
    assert_all_ok(
        &sink
            .deliver_fenced(std::slice::from_ref(&c), delivery)
            .await,
    );

    let entries = read_stream(&redis.url(), "walle:src:public:t").await;
    assert_eq!(entries.len(), 1);
    let names: Vec<&str> = entries[0].1.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        names,
        [
            "payload",
            HEADER_IDEMPOTENCY_KEY,
            HEADER_SCHEMA_VERSION,
            HEADER_OP,
            HEADER_ORIGIN,
            HEADER_SOURCE,
            HEADER_PAYLOAD_VERSION,
            HEADER_PIPELINE,
            HEADER_PARTITION,
            HEADER_EPOCH,
        ]
    );
    let value = |n: &str| field(&entries[0], n).unwrap().to_vec();
    assert_eq!(
        value("payload"),
        serde_json::to_vec(&ChangeV1::with_offset(&c, Some(42))).unwrap()
    );
    assert_eq!(value(HEADER_IDEMPOTENCY_KEY), id(&c).into_bytes());
    assert_eq!(value(HEADER_SCHEMA_VERSION), b"1");
    assert_eq!(value(HEADER_OP), b"insert");
    assert_eq!(value(HEADER_ORIGIN), b"stream");
    assert_eq!(value(HEADER_SOURCE), b"src");
    assert_eq!(value(HEADER_PAYLOAD_VERSION), b"1");
    assert_eq!(value(HEADER_PIPELINE), b"p1");
    assert_eq!(value(HEADER_PARTITION), b"3");
    assert_eq!(value(HEADER_EPOCH), b"9");

    // Unfenced: no fencing fields and no offset.
    let d = change("src", 8, 2);
    assert_all_ok(&sink.deliver(std::slice::from_ref(&d)).await);
    let entries = read_stream(&redis.url(), "walle:src:public:t").await;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1].1.len(), 7);
    assert_eq!(
        field(&entries[1], "payload").unwrap().to_vec(),
        serde_json::to_vec(&ChangeV1::new(&d)).unwrap()
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn per_key_order_per_stream() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "o:{table}", json!({"max_pipeline": 7}));
    let tables = ["a", "b", "c"];
    // 2,000 changes over 20 keys; a key stays in one table.
    let batch: Vec<Change> = (0..2000u64)
        .map(|i| {
            let key = (i * 7919 % 20) as i64;
            change_in(tables[key as usize % 3], i + 1, key)
        })
        .collect();
    assert_all_ok(&sink.deliver(&batch).await);
    let mut total = 0;
    for t in tables {
        let entries = read_stream(&redis.url(), &format!("o:{t}")).await;
        let stored = indexes(&entries, &batch);
        assert!(stored.iter().all(|&i| batch[i].table == t));
        // Every change once, each key in log order.
        let mut sorted = stored.clone();
        sorted.dedup();
        assert_eq!(sorted.len(), stored.len(), "no duplicates");
        assert_per_key_order(&stored, &batch);
        total += stored.len();
    }
    assert_eq!(total, 2000);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn hot_key_batch_is_delivered_in_order() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "hot", json!({}));
    let batch: Vec<Change> = (1..=500).map(|i| change("src", i, 1)).collect();
    let started = Instant::now();
    assert_all_ok(&sink.deliver(&batch).await);
    eprintln!(
        "hot key: 500 changes of one key delivered in {:?}",
        started.elapsed()
    );
    let stored = indexes(&read_stream(&redis.url(), "hot").await, &batch);
    assert_eq!(stored, (0..500).collect::<Vec<_>>());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn template_routes_per_table() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "walle:{table}", json!({}));
    let batch = vec![
        change_in("x", 1, 1),
        change_in("y", 2, 1),
        change_in("x", 3, 2),
    ];
    assert_all_ok(&sink.deliver(&batch).await);
    assert_eq!(
        indexes(&read_stream(&redis.url(), "walle:x").await, &batch),
        [0, 2]
    );
    assert_eq!(
        indexes(&read_stream(&redis.url(), "walle:y").await, &batch),
        [1]
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn route_stream_and_fields() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "walle:{table}", json!({}));
    let mut a = change("src", 1, 1);
    routed(&mut a, Some("custom:1"), &[("tenant", "acme")]);
    let mut b = change("src", 2, 2);
    routed(&mut b, None, &[("walle-x", "no")]);
    let c = change("src", 3, 3);
    let outcome = sink.deliver(&[a.clone(), b, c.clone()]).await;
    assert!(outcome[0].is_ok(), "{outcome:?}");
    assert_eq!(outcome[1].as_ref().unwrap_err().class, ErrorClass::Fatal);
    assert!(outcome[2].is_ok(), "{outcome:?}");

    let custom = read_stream(&redis.url(), "custom:1").await;
    assert_eq!(custom.len(), 1);
    assert_eq!(id_of(&custom[0]), id(&a));
    let last = custom[0].1.last().unwrap();
    assert_eq!((last.0.as_str(), &last.1[..]), ("tenant", &b"acme"[..]));
    let plain = read_stream(&redis.url(), "walle:t").await;
    assert_eq!(plain.len(), 1);
    assert_eq!(id_of(&plain[0]), id(&c));
}

/// Review Focus 4: a key that is a hash fails only its own table's changes.
#[tokio::test]
#[ignore = "needs Docker"]
async fn wrongtype_stream_fails_alone() {
    let redis = RedisContainer::start().await;
    command(redis.port(), &["HSET", "w:bad", "f", "v"]).unwrap();
    let sink = sink(&redis.url(), "w:{table}", json!({"max_pipeline": 4}));
    let tables = ["good1", "bad", "good2"];
    let batch: Vec<Change> = (0..60u64)
        .map(|i| change_in(tables[(i % 3) as usize], i + 1, (i % 9) as i64))
        .collect();
    let outcome = sink.deliver(&batch).await;
    let mut first_of_key = std::collections::HashSet::new();
    for (i, (c, o)) in batch.iter().zip(&outcome).enumerate() {
        if c.table == "bad" {
            let e = o.as_ref().unwrap_err();
            if first_of_key.insert(c.group_key()) {
                assert_eq!(e.class, ErrorClass::Fatal, "{i}: {}", e.message);
                assert!(e.message.contains("WRONGTYPE"), "{}", e.message);
            } else {
                assert_eq!(e.class, ErrorClass::Retryable, "{i}");
                assert_eq!(e.message, EARLIER_KEY_FAILED);
            }
        } else {
            assert!(o.is_ok(), "{i}: {o:?}");
        }
    }
    for t in ["good1", "good2"] {
        let stored = indexes(&read_stream(&redis.url(), &format!("w:{t}")).await, &batch);
        assert_eq!(stored.len(), 20);
        assert_per_key_order(&stored, &batch);
    }
    assert_eq!(command(redis.port(), &["TYPE", "w:bad"]).unwrap(), "+hash");
}

/// Review Focus 5: a restart while pipelines are in flight loses nothing acked `Ok`; the rest
/// lands afterwards, each key in order (duplicates allowed).
#[tokio::test]
#[ignore = "needs Docker"]
async fn restart_mid_pipeline_loses_nothing_acked() {
    let redis = RedisContainer::start_with(RedisServerConfig::Aof).await;
    let sink = Arc::new(sink(
        &redis.url(),
        "r",
        json!({"max_pipeline": 50, "response_timeout_ms": 5000}),
    ));
    let batch: Arc<Vec<Change>> = Arc::new(
        (0..30_000u64)
            .map(|i| change("src", i + 1, (i % 100) as i64))
            .collect(),
    );
    let task = {
        let (sink, batch) = (sink.clone(), batch.clone());
        tokio::spawn(async move { sink.deliver(&batch).await })
    };
    // Restart once the delivery has started.
    let port = redis.port();
    loop {
        let len = tokio::task::spawn_blocking(move || command(port, &["XLEN", "r"]))
            .await
            .unwrap();
        if len.is_ok_and(|l| l != ":0") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    redis.restart().await;
    let outcome = task.await.unwrap();
    let acked: Vec<usize> = (0..batch.len()).filter(|&i| outcome[i].is_ok()).collect();
    assert!(
        !acked.is_empty() && acked.len() < batch.len(),
        "the restart landed mid-delivery: {} of {} acked",
        acked.len(),
        batch.len()
    );
    assert!(
        outcome.iter().all(|o| o
            .as_ref()
            .err()
            .is_none_or(|e| e.class == ErrorClass::Retryable)),
        "nothing Fatal"
    );

    // Redeliver what was not acked, in batch order, until all is acked.
    let mut pending: Vec<usize> = (0..batch.len()).filter(|&i| outcome[i].is_err()).collect();
    let deadline = Instant::now() + Duration::from_secs(60);
    while !pending.is_empty() {
        assert!(Instant::now() < deadline, "{} never acked", pending.len());
        let retry: Vec<Change> = pending.iter().map(|&i| batch[i].clone()).collect();
        let outcome = sink.deliver(&retry).await;
        pending = pending
            .into_iter()
            .zip(outcome)
            .filter(|(_, o)| o.is_err())
            .map(|(i, _)| i)
            .collect();
        if !pending.is_empty() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    let stored = indexes(&read_stream(&redis.url(), "r").await, &batch);
    let present: std::collections::HashSet<usize> = stored.iter().copied().collect();
    assert_eq!(present.len(), batch.len(), "every change is stored");
    for i in acked {
        assert!(present.contains(&i), "change {i} was acked but is missing");
    }
    assert_per_key_order(&stored, &batch);
    eprintln!(
        "restart: {} entries stored for {} changes ({} duplicates)",
        stored.len(),
        batch.len(),
        stored.len() - batch.len()
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn outage_is_retryable_then_recovers() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "out", json!({"response_timeout_ms": 2000}));
    assert_all_ok(&sink.deliver(&[change("src", 1, 1)]).await);
    redis.stop().await;
    let started = Instant::now();
    let outcome = sink
        .deliver(&[change("src", 2, 1), change("src", 3, 2)])
        .await;
    for o in &outcome {
        assert_eq!(
            o.as_ref().unwrap_err().class,
            ErrorClass::Retryable,
            "{o:?}"
        );
    }
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "{:?}",
        started.elapsed()
    );
    redis.start_again().await;
    let batch = [change("src", 2, 1), change("src", 3, 2)];
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let outcome = sink.deliver(&batch).await;
        if outcome.iter().all(Result::is_ok) {
            break;
        }
        assert!(Instant::now() < deadline, "never recovered: {outcome:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let ids: Vec<String> = read_stream(&redis.url(), "out")
        .await
        .iter()
        .map(id_of)
        .collect();
    assert!(
        ids.contains(&id(&batch[0])) && ids.contains(&id(&batch[1])),
        "{ids:?}"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn oom_is_retryable() {
    let redis = RedisContainer::start_with(RedisServerConfig::MaxMemory {
        bytes: 2 * 1024 * 1024,
        policy: "noeviction".into(),
    })
    .await;
    let sink = sink(&redis.url(), "oom", json!({}));
    let big = |lsn: u64| {
        let mut c = change("src", lsn, lsn as i64);
        c.after = Some(Row(vec![
            Value::Int(lsn as i64),
            Value::Text("x".repeat(20_000)),
        ]));
        c
    };
    let mut lsn = 0;
    let failed = loop {
        assert!(lsn < 2_000, "never ran out of memory");
        let batch: Vec<Change> = (0..10)
            .map(|_| {
                lsn += 1;
                big(lsn)
            })
            .collect();
        let outcome = sink.deliver(&batch).await;
        if let Some(e) = outcome.iter().find_map(|o| o.as_ref().err()) {
            assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
            assert!(e.message.contains("OOM"), "{}", e.message);
            break batch
                .into_iter()
                .zip(outcome)
                .filter(|(_, o)| o.is_err())
                .map(|(c, _)| c)
                .collect::<Vec<_>>();
        }
    };
    assert_eq!(
        command(redis.port(), &["CONFIG", "SET", "maxmemory", "0"]).unwrap(),
        "+OK"
    );
    assert_all_ok(&sink.deliver(&failed).await);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn noperm_is_retryable() {
    let redis = RedisContainer::start_with(RedisServerConfig::Acl {
        user: "walle".into(),
        password: "pw-secret-1".into(),
        allow: "~allowed:* +@all".into(),
    })
    .await;
    let allowed = sink(&redis.url(), "allowed:{table}", json!({}));
    assert_all_ok(&allowed.deliver(&[change("src", 1, 1)]).await);
    let denied = sink(&redis.url(), "denied:{table}", json!({"max_pipeline": 2}));
    let batch: Vec<Change> = (1..=6).map(|i| change("src", i, i as i64)).collect();
    let outcome = denied.deliver(&batch).await;
    for o in &outcome {
        let e = o.as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
        assert!(!e.message.contains("pw-secret-1"), "{}", e.message);
    }
    let first = outcome[0].as_ref().unwrap_err();
    assert!(first.message.contains("NOPERM"), "{}", first.message);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn wrong_password_is_retryable() {
    let redis = RedisContainer::start_with(RedisServerConfig::Acl {
        user: "walle".into(),
        password: "pw-secret-1".into(),
        allow: "~* +@all".into(),
    })
    .await;
    let port = redis.port();
    let in_url = sink(
        &format!("redis://walle:wrong-pw-9@127.0.0.1:{port}"),
        "s",
        json!({}),
    );
    let in_auth = sink(
        &format!("redis://127.0.0.1:{port}"),
        "s",
        json!({"auth": {"username": "walle", "password": "wrong-pw-9"}}),
    );
    for sink in [in_url, in_auth] {
        let started = Instant::now();
        let outcome = sink.deliver(&[change("src", 1, 1)]).await;
        let e = outcome[0].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
        assert!(!e.message.contains("wrong-pw-9"), "{}", e.message);
        // The server's refusal, promptly, not a connect timeout hiding it.
        assert!(e.message.contains("WRONGPASS"), "{}", e.message);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
    }
    // The right password in `auth` works.
    let right = sink(
        &format!("redis://127.0.0.1:{port}"),
        "s",
        json!({"auth": {"username": "walle", "password": "pw-secret-1"}}),
    );
    assert_all_ok(&right.deliver(&[change("src", 1, 1)]).await);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn tls_with_custom_ca() {
    let redis = RedisContainer::start_with(RedisServerConfig::Tls { mtls: false }).await;
    let files = RedisContainer::tls_files();
    // Without the CA the server's certificate is not trusted.
    let untrusted = sink(&redis.url(), "tls", json!({"connect_timeout_ms": 2000}));
    let e = untrusted
        .deliver(&[change("src", 1, 1)])
        .await
        .remove(0)
        .unwrap_err();
    assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
    let trusted = sink(&redis.url(), "tls", json!({"tls": {"ca_file": files.ca}}));
    let c = change("src", 1, 1);
    assert_all_ok(&trusted.deliver(std::slice::from_ref(&c)).await);
    let entries = read_stream_tls(&redis.url(), "tls", &files.ca, None).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(id_of(&entries[0]), id(&c));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn mtls_client_certificate() {
    let redis = RedisContainer::start_with(RedisServerConfig::Tls { mtls: true }).await;
    let files = RedisContainer::tls_files();
    let no_cert = sink(
        &redis.url(),
        "mtls",
        json!({"connect_timeout_ms": 2000, "tls": {"ca_file": files.ca}}),
    );
    let e = no_cert
        .deliver(&[change("src", 1, 1)])
        .await
        .remove(0)
        .unwrap_err();
    assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
    let with_cert = sink(
        &redis.url(),
        "mtls",
        json!({"tls": {"ca_file": files.ca, "cert_file": files.cert, "key_file": files.key}}),
    );
    let c = change("src", 1, 1);
    assert_all_ok(&with_cert.deliver(std::slice::from_ref(&c)).await);
    let entries = read_stream_tls(
        &redis.url(),
        "mtls",
        &files.ca,
        Some((&files.cert, &files.key)),
    )
    .await;
    assert_eq!(entries.len(), 1);
    assert_eq!(id_of(&entries[0]), id(&c));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn max_len_trims_approximately() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "trim", json!({"max_len": 100}));
    for round in 0..10u64 {
        let batch: Vec<Change> = (0..100u64)
            .map(|i| change("src", round * 100 + i + 1, i as i64))
            .collect();
        assert_all_ok(&sink.deliver(&batch).await);
    }
    let len = command(redis.port(), &["XLEN", "trim"]).unwrap();
    let len: u64 = len.trim_start_matches(':').parse().unwrap();
    // `MAXLEN ~` trims whole stream nodes (100 entries each by default): at least 100 stay, and
    // far fewer than the 1,000 appended.
    eprintln!("max_len 100: {len} entries after 1000 appended");
    assert!((100..=300).contains(&len), "{len}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn cluster_delivers_and_keeps_order() {
    let redis = RedisContainer::start_with(RedisServerConfig::Cluster).await;
    let sink = sink(
        &redis.url(),
        "c:{table}",
        json!({"cluster": true, "max_pipeline": 16}),
    );
    let tables = ["a", "b", "c"];
    let batch: Vec<Change> = (0..300u64)
        .map(|i| {
            let key = (i % 30) as i64;
            change_in(tables[key as usize % 3], i + 1, key)
        })
        .collect();
    assert_all_ok(&sink.deliver(&batch).await);
    let mut total = 0;
    for t in tables {
        let stored = indexes(&read_stream(&redis.url(), &format!("c:{t}")).await, &batch);
        assert_per_key_order(&stored, &batch);
        total += stored.len();
    }
    assert_eq!(total, 300);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn wait_aof_local_confirms() {
    let redis = RedisContainer::start_with(RedisServerConfig::Aof).await;
    let sink = sink(
        &redis.url(),
        "aof",
        json!({"wait_aof": {"local": true, "timeout_ms": 5000}, "max_pipeline": 10}),
    );
    let batch: Vec<Change> = (1..=25).map(|i| change("src", i, i as i64 % 4)).collect();
    assert_all_ok(&sink.deliver(&batch).await);
    assert_eq!(read_stream(&redis.url(), "aof").await.len(), 25);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn wait_aof_without_aof_is_retryable() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "noaof", json!({"wait_aof": {"local": true}}));
    let outcome = sink
        .deliver(&[change("src", 1, 1), change("src", 2, 2)])
        .await;
    for o in &outcome {
        let e = o.as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
        assert!(e.message.contains("WAITAOF"), "{}", e.message);
    }
}

/// Valid until the stream has an entry: it flips once the first pipeline is stored.
struct FlipsAfterFirstWrite {
    port: u16,
    key: &'static str,
}

impl DeliveryFence for FlipsAfterFirstWrite {
    fn is_valid(&self) -> bool {
        command(self.port, &["XLEN", self.key]).unwrap() == ":0"
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn fence_lost_between_pipelines() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "fenced", json!({"max_pipeline": 10}));
    let batch: Vec<Change> = (1..=100).map(|i| change("src", i, i as i64)).collect();
    let offsets: Vec<u64> = (0..100).collect();
    let fence = FlipsAfterFirstWrite {
        port: redis.port(),
        key: "fenced",
    };
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: 1,
        offsets: &offsets,
        fence: &fence,
    };
    let outcome = sink.deliver_fenced(&batch, delivery).await;
    let stored = read_stream(&redis.url(), "fenced").await;
    assert!(!stored.is_empty() && stored.len() <= 10, "{}", stored.len());
    let acked = outcome.iter().filter(|o| o.is_ok()).count();
    assert_eq!(acked, stored.len());
    for o in &outcome[acked..] {
        let e = o.as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert_eq!(e.message, FENCE_LOST_NOT_SENT);
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn traceparent_inside_sampled_span() {
    use tracing::Instrument as _;

    let redis = RedisContainer::start().await;
    let capture = walle_telemetry::testing::TraceCapture::new(1.0);
    let _guard = tracing::subscriber::set_default(capture.subscriber());

    let trace = "0af7651916cd43dd8448eb211c80319c";
    let traceparent = format!("00-{trace}-b7ad6b7169203331-01");
    let span = walle_telemetry::trace::deliver_span(&[&traceparent]);
    let sink = sink(&redis.url(), "traced", json!({}));
    assert_all_ok(&sink.deliver(&[change("src", 1, 1)]).instrument(span).await);

    let entries = read_stream(&redis.url(), "traced").await;
    assert_eq!(entries.len(), 1);
    let header = String::from_utf8(
        field(&entries[0], HEADER_TRACEPARENT)
            .expect("traceparent")
            .to_vec(),
    )
    .unwrap();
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

    // Outside any sampled span, no field.
    assert_all_ok(&sink.deliver(&[change("src", 2, 2)]).await);
    let entries = read_stream(&redis.url(), "traced").await;
    assert_eq!(entries.len(), 2);
    assert_eq!(field(&entries[1], HEADER_TRACEPARENT), None);
}

/// Valid until `lost` is set.
struct FlagFence {
    lost: std::sync::atomic::AtomicBool,
}

impl DeliveryFence for FlagFence {
    fn is_valid(&self) -> bool {
        !self.lost.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// A Cluster write that fails is not retried inside redis-rs. The node stops serving its slots
/// (`CLUSTERDOWN`, which redis-rs by default waits on and retries, 16 times with backoff, within
/// the response timeout), the pipeline goes out, the fence is lost, then the slots are served
/// again: nothing is written after the lost fence and the outcome is `Retryable`, not `Ok`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn cluster_failed_write_is_not_retried_after_the_fence_is_lost() {
    let redis = RedisContainer::start_with(RedisServerConfig::Cluster).await;
    let port = redis.port();
    let sink = Arc::new(sink(
        &redis.url(),
        "cf",
        json!({"cluster": true, "response_timeout_ms": 20000}),
    ));
    assert_all_ok(&sink.deliver(&[change("src", 1, 1)]).await);
    assert_eq!(
        command(port, &["CLUSTER", "DELSLOTSRANGE", "0", "16383"]).unwrap(),
        "+OK"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let info = command(port, &["CLUSTER", "INFO"]).unwrap();
    assert!(info.contains("cluster_slots_assigned:0"), "{info}");
    assert_eq!(
        command(port, &["XADD", "cf", "*", "f", "v"]).unwrap(),
        "-CLUSTERDOWN Hash slot not served"
    );

    let fence = Arc::new(FlagFence { lost: false.into() });
    let started = Instant::now();
    let task = {
        let (sink, fence) = (sink.clone(), fence.clone());
        tokio::spawn(async move {
            let delivery = Delivery {
                pipeline: "p",
                partition: 0,
                epoch: 1,
                offsets: &[1],
                fence: &*fence,
            };
            sink.deliver_fenced(&[change("src", 2, 2)], delivery).await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    fence.lost.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        command(port, &["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]).unwrap(),
        "+OK"
    );
    let outcome = tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .expect("delivery returned")
        .unwrap();
    eprintln!(
        "cluster: outcome after {:?}: {outcome:?}",
        started.elapsed()
    );
    let e = outcome[0].as_ref().unwrap_err();
    assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
    // Nothing lands later either: once the node serves again, only the entry from before.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    let len = loop {
        let len = command(port, &["XLEN", "cf"]).unwrap();
        if !len.starts_with("-CLUSTERDOWN") || Instant::now() > deadline {
            break len;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(len, ":1");
}

/// Valid for its first `valid` checks, then lost.
struct LostAfter {
    calls: std::sync::atomic::AtomicUsize,
    valid: usize,
}

impl DeliveryFence for LostAfter {
    fn is_valid(&self) -> bool {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < self.valid
    }
}

/// The fence turns invalid between the engine's check and the pipeline going out: the sink's own
/// check right before redis-rs stops it, so nothing is written.
#[tokio::test]
#[ignore = "needs Docker"]
async fn fence_lost_after_the_engine_check_is_not_sent() {
    let redis = RedisContainer::start().await;
    let sink = sink(&redis.url(), "late", json!({}));
    let fence = LostAfter {
        calls: 0.into(),
        valid: 1,
    };
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: 1,
        offsets: &[0, 1],
        fence: &fence,
    };
    let outcome = sink
        .deliver_fenced(&[change("src", 1, 1), change("src", 2, 2)], delivery)
        .await;
    for o in &outcome {
        let e = o.as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert_eq!(e.message, FENCE_LOST_NOT_SENT);
    }
    assert_eq!(command(redis.port(), &["EXISTS", "late"]).unwrap(), ":0");
}
