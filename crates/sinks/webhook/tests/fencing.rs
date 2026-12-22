//! Fenced delivery ([`Sink::deliver_fenced`]): the `walle-partition` and `walle-epoch` headers,
//! each change's log `offset` in the body, and a body streamed in chunks that stops the moment
//! the delivery's fence turns invalid (or the delivery is dropped), so a worker that lost its
//! partition mid-request never completes it. The abort tests run against a raw TCP server that
//! reads the request head and the first part of the body, then stops reading until told to go on,
//! so the client's write blocks mid-body deterministically.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use walle_core::cluster::{GuardClock, LeaseGuard, LeaseHandback, LeaseName, ManualClock};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::sink::{AlwaysValid, Delivery, DeliveryFence, ErrorClass, Sink, SinkFactory};
use walle_core::{Change, Route, RouteValue, Row, Value};
use walle_sink_webhook::{WebhookConfig, WebhookSink, WebhookSinkFactory};
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry, change};
use walle_worker::{Assignment, Worker, WorkerConfig};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Body bytes the pausing server reads before it stops reading.
const PAUSE_AFTER: usize = 64 * 1024;
/// Time for the client's write to fill the socket buffers and block once the server pauses.
const STALL: Duration = Duration::from_millis(300);
const WAIT: Duration = Duration::from_secs(20);
const PARTITION: u32 = 3;
const EPOCH: u64 = 7;

/// A request as the raw server saw it: the lowercased head, the body bytes read, and whether the
/// body was complete under its framing (`content-length` reached, or the chunked terminator).
#[derive(Debug, Clone)]
struct Received {
    head: String,
    body: Vec<u8>,
    complete: bool,
}

impl Received {
    fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().find_map(|line| {
            let (n, v) = line.split_once(':')?;
            (n.trim() == name).then(|| v.trim())
        })
    }
}

/// One request per connection, recorded when the connection ends, even one that ends before its
/// head; a complete request is answered `200` and the connection closed.
struct RawServer {
    url: String,
    received: Arc<Mutex<Vec<Received>>>,
    paused: Arc<Notify>,
    resume: watch::Sender<bool>,
}

impl RawServer {
    /// `pause`: stop reading after the head and [`PAUSE_AFTER`] body bytes until [`resume`].
    async fn start(pause: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        let received = Arc::new(Mutex::new(Vec::new()));
        let paused = Arc::new(Notify::new());
        let resume = watch::channel(false).0;
        let (r, p, rx) = (received.clone(), paused.clone(), resume.subscribe());
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(serve(stream, pause, p.clone(), rx.clone(), r.clone()));
            }
        });
        Self {
            url,
            received,
            paused,
            resume,
        }
    }

    async fn wait_paused(&self) {
        tokio::time::timeout(WAIT, self.paused.notified())
            .await
            .expect("the server paused mid-body");
    }

    fn resume(&self) {
        self.resume.send_replace(true);
    }

    /// The first `n` requests, once their connections have ended.
    async fn finished(&self, n: usize) -> Vec<Received> {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let got = self.received.lock().unwrap().clone();
            if got.len() >= n {
                return got;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {n} finished requests, have {}",
                got.len()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// A connection that ends before its head is recorded as an incomplete request: an abort before
/// hyper wrote anything (the fence lost before the last chunk, every earlier chunk still in its
/// buffer) is a connection closed with no bytes, and a test waiting for the request must see it.
#[tokio::test]
async fn a_connection_closed_before_its_head_is_recorded() {
    let server = RawServer::start(false).await;
    let addr = server
        .url
        .trim_start_matches("http://")
        .trim_end_matches("/hook");
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"POST /hook HTTP/1.1\r\nhost")
        .await
        .unwrap();
    drop(stream);
    drop(TcpStream::connect(addr).await.unwrap());
    let received = server.finished(2).await;
    assert!(received.iter().all(|r| !r.complete && r.head.is_empty()));
    let mut bodies: Vec<&[u8]> = received.iter().map(|r| r.body.as_slice()).collect();
    bodies.sort_unstable();
    assert_eq!(bodies, [&b""[..], &b"POST /hook HTTP/1.1\r\nhost"[..]]);
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

async fn serve(
    mut stream: TcpStream,
    pause: bool,
    paused: Arc<Notify>,
    mut resume: watch::Receiver<bool>,
    received: Arc<Mutex<Vec<Received>>>,
) {
    let mut buf = Vec::new();
    let mut tmp = vec![0u8; 64 * 1024];
    let head_end = loop {
        if let Some(i) = find(&buf, b"\r\n\r\n") {
            break i + 4;
        }
        match stream.read(&mut tmp).await {
            // Cut off before its head: hyper buffers the head and the approved chunks until the
            // body stream yields, so a fence lost before the last chunk can abort a request
            // before any of it was written. It is recorded, never complete.
            Ok(0) | Err(_) => {
                received.lock().unwrap().push(Received {
                    head: String::new(),
                    body: buf,
                    complete: false,
                });
                return;
            }
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
    let mut body = buf.split_off(head_end);
    let mut request = Received {
        head,
        body: Vec::new(),
        complete: false,
    };
    let length: Option<usize> = request.header("content-length").map(|v| v.parse().unwrap());
    let chunked = request
        .header("transfer-encoding")
        .is_some_and(|v| v.contains("chunked"));
    let complete = |body: &[u8]| match length {
        Some(n) => body.len() >= n,
        None => chunked && body.ends_with(b"0\r\n\r\n"),
    };
    let mut must_pause = pause;
    while !complete(&body) {
        if must_pause && body.len() >= PAUSE_AFTER {
            must_pause = false;
            paused.notify_one();
            let _ = resume.wait_for(|go| *go).await;
        }
        match stream.read(&mut tmp).await {
            Ok(0) | Err(_) => break,
            Ok(n) => body.extend_from_slice(&tmp[..n]),
        }
    }
    request.complete = complete(&body);
    if request.complete {
        let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await;
    }
    request.body = body;
    received.lock().unwrap().push(request);
}

/// A fence the test turns invalid.
#[derive(Default)]
struct Flag(AtomicBool);

impl Flag {
    fn lose(&self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl DeliveryFence for Flag {
    fn is_valid(&self) -> bool {
        !self.0.load(Ordering::SeqCst)
    }
}

fn sink_for(url: &str) -> WebhookSink {
    WebhookSink::new(serde_json::from_value(json!({ "url": url })).unwrap()).unwrap()
}

/// A change at `lsn` whose row carries `bytes` of text.
fn big_change(lsn: u64, bytes: usize) -> Change {
    let mut c = change("s", lsn, lsn as i64);
    c.after = Some(Row(vec![
        Value::Int(lsn as i64),
        Value::Text("x".repeat(bytes)),
    ]));
    c
}

/// About 32 MiB of JSON: far more than the socket buffers and hyper's write buffer hold, so the
/// write blocks mid-body while the server is not reading.
fn big_batch() -> Vec<Change> {
    (0..128).map(|lsn| big_change(lsn, 256 * 1024)).collect()
}

fn body_offsets(body: &[u8]) -> Vec<Option<u64>> {
    let body: serde_json::Value = serde_json::from_slice(body).unwrap();
    body["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c.get("offset").map(|o| o.as_u64().unwrap()))
        .collect()
}

fn assert_all_retryable(outcome: &[Result<(), walle_core::sink::SinkError>], len: usize) {
    assert_eq!(outcome.len(), len);
    for o in outcome {
        let e = o.as_ref().expect_err("the aborted delivery failed");
        assert_eq!(e.class, ErrorClass::Retryable, "{e:?}");
    }
}

/// The fence turns invalid while the body write is blocked: the request is cut off mid-body and
/// never completes at the receiver, and the batch fails retryable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_fence_aborts_the_request_mid_body() {
    let server = RawServer::start(true).await;
    let sink = Arc::new(sink_for(&server.url));
    let fence = Arc::new(Flag::default());
    let batch = big_batch();
    let len = batch.len();
    let call = tokio::spawn({
        let (sink, fence) = (sink.clone(), fence.clone());
        async move {
            let offsets: Vec<u64> = (0..batch.len() as u64).collect();
            let delivery = Delivery {
                pipeline: "p",
                partition: PARTITION,
                epoch: EPOCH,
                offsets: &offsets,
                fence: &*fence,
            };
            sink.deliver_fenced(&batch, delivery).await
        }
    });
    server.wait_paused().await;
    tokio::time::sleep(STALL).await;
    fence.lose();
    server.resume();

    let outcome = tokio::time::timeout(WAIT, call)
        .await
        .expect("the delivery returns")
        .unwrap();
    let received = server.finished(1).await;
    assert!(
        !received[0].complete,
        "the receiver got a complete request after the fence was lost ({} body bytes, head {:?})",
        received[0].body.len(),
        received[0].head
    );
    assert_all_retryable(&outcome, len);
}

/// A fenced delivery dropped while its body write is blocked (the worker's lease race losing)
/// stops writing: the request never completes at the receiver.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_delivery_aborts_the_request_mid_body() {
    let server = RawServer::start(true).await;
    let sink = Arc::new(sink_for(&server.url));
    let call = tokio::spawn({
        let sink = sink.clone();
        async move {
            let batch = big_batch();
            let offsets: Vec<u64> = (0..batch.len() as u64).collect();
            let delivery = Delivery {
                pipeline: "p",
                partition: PARTITION,
                epoch: EPOCH,
                offsets: &offsets,
                fence: &AlwaysValid,
            };
            sink.deliver_fenced(&batch, delivery).await
        }
    });
    server.wait_paused().await;
    tokio::time::sleep(STALL).await;
    call.abort();
    let _ = call.await;
    server.resume();

    let received = server.finished(1).await;
    assert!(
        !received[0].complete,
        "the receiver got a complete request after the delivery was dropped ({} body bytes)",
        received[0].body.len()
    );
}

/// With a valid fence the request is complete: the fencing headers, an exact `content-length`
/// (no chunked framing), each change's offset, and the same body otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn valid_fence_delivers_a_complete_framed_request() {
    let server = RawServer::start(false).await;
    let sink = sink_for(&server.url);
    // Several 64 KiB chunks, the last one partial.
    let batch: Vec<Change> = (0..3).map(|lsn| big_change(lsn, 100 * 1024)).collect();
    let offsets = [10, 11, 15];
    let outcome = sink
        .deliver_fenced(
            &batch,
            Delivery {
                pipeline: "p",
                partition: PARTITION,
                epoch: EPOCH,
                offsets: &offsets,
                fence: &AlwaysValid,
            },
        )
        .await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");

    let received = server.finished(1).await;
    let r = &received[0];
    assert!(r.complete);
    assert_eq!(r.header("walle-pipeline"), Some("p"));
    assert_eq!(r.header("walle-partition"), Some("3"));
    assert_eq!(r.header("walle-epoch"), Some("7"));
    assert_eq!(r.header("content-type"), Some("application/json"));
    assert_eq!(
        r.header("content-length"),
        Some(r.body.len().to_string().as_str())
    );
    assert_eq!(r.header("transfer-encoding"), None);
    assert!(r.body.len() > 4 * 64 * 1024);
    assert_eq!(body_offsets(&r.body), [Some(10), Some(11), Some(15)]);
}

async fn server_with(status: u16) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(status))
        .mount(&server)
        .await;
    server
}

fn routed(mut c: Change, path: &str, headers: &[(&str, &str)]) -> Change {
    let mut fields = BTreeMap::new();
    fields.insert("path".to_owned(), RouteValue::Text(path.to_owned()));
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
    c
}

/// Each run of a routed batch carries the headers and the offsets of its own changes; the
/// idempotency key and the rest of the body are what `deliver` sends.
#[tokio::test]
async fn fenced_runs_carry_headers_and_their_offsets() {
    let server = server_with(200).await;
    let sink = sink_for(&server.uri());
    let batch = vec![
        routed(change("s", 0, 1), "/a", &[]),
        routed(change("s", 1, 2), "/a", &[]),
        routed(change("s", 2, 3), "/b", &[]),
    ];
    let offsets = [5, 6, 9];
    let outcome = sink
        .deliver_fenced(
            &batch,
            Delivery {
                pipeline: "p",
                partition: PARTITION,
                epoch: EPOCH,
                offsets: &offsets,
                fence: &AlwaysValid,
            },
        )
        .await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    let fenced = server.received_requests().await.unwrap();
    assert_eq!(fenced.len(), 2);
    for r in &fenced {
        assert_eq!(r.headers["walle-pipeline"], "p");
        assert_eq!(r.headers["walle-partition"], "3");
        assert_eq!(r.headers["walle-epoch"], "7");
    }
    assert_eq!(fenced[0].url.path(), "/a");
    assert_eq!(body_offsets(&fenced[0].body), [Some(5), Some(6)]);
    assert_eq!(fenced[1].url.path(), "/b");
    assert_eq!(body_offsets(&fenced[1].body), [Some(9)]);

    // The same batch unfenced: no fencing headers, no offsets, otherwise identical requests.
    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    assert!(sink.deliver(&batch).await.iter().all(Result::is_ok));
    let plain = server.received_requests().await.unwrap();
    assert_eq!(plain.len(), 2);
    for (p, f) in plain.iter().zip(&fenced) {
        assert!(p.headers.get("walle-pipeline").is_none());
        assert!(p.headers.get("walle-partition").is_none());
        assert!(p.headers.get("walle-epoch").is_none());
        assert_eq!(p.headers["idempotency-key"], f.headers["idempotency-key"]);
        let p_body: serde_json::Value = serde_json::from_slice(&p.body).unwrap();
        let mut f_body: serde_json::Value = serde_json::from_slice(&f.body).unwrap();
        assert!(body_offsets(&p.body).iter().all(Option::is_none));
        for c in f_body["changes"].as_array_mut().unwrap() {
            c.as_object_mut().unwrap().remove("offset");
        }
        assert_eq!(p_body, f_body);
    }
}

/// An `offsets` slice shorter than the batch (a caller bug) does not panic: the changes without
/// one are sent without `offset`.
#[tokio::test]
async fn missing_offsets_are_omitted() {
    let server = server_with(200).await;
    let sink = sink_for(&server.uri());
    let batch = vec![change("s", 0, 1), change("s", 1, 2)];
    let outcome = sink
        .deliver_fenced(
            &batch,
            Delivery {
                pipeline: "p",
                partition: PARTITION,
                epoch: EPOCH,
                offsets: &[4],
                fence: &AlwaysValid,
            },
        )
        .await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    let requests = server.received_requests().await.unwrap();
    assert_eq!(body_offsets(&requests[0].body), [Some(4), None]);
}

/// A fence that is already invalid sends nothing.
#[tokio::test]
async fn invalid_fence_sends_nothing() {
    let server = server_with(200).await;
    let sink = sink_for(&server.uri());
    let fence = Flag::default();
    fence.lose();
    let batch = vec![change("s", 0, 1), change("s", 1, 2)];
    let outcome = sink
        .deliver_fenced(
            &batch,
            Delivery {
                pipeline: "p",
                partition: PARTITION,
                epoch: EPOCH,
                offsets: &[0, 1],
                fence: &fence,
            },
        )
        .await;
    assert_all_retryable(&outcome, 2);
    assert!(server.received_requests().await.unwrap().is_empty());
}

/// `walle-` headers are walle's own: a route cannot set them (any case).
#[tokio::test]
async fn walle_prefixed_route_headers_are_fatal() {
    let server = server_with(200).await;
    let sink = sink_for(&server.uri());
    for name in [
        "walle-pipeline",
        "walle-partition",
        "Walle-Epoch",
        "WALLE-custom",
    ] {
        let c = routed(change("s", 0, 1), "/a", &[(name, "x")]);
        let outcome = sink.deliver(&[c]).await;
        let e = outcome[0].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        assert_eq!(e.message, format!("header {name} is set by walle"));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

/// `walle-` headers are walle's own: the sink config cannot set them (any case).
#[test]
fn walle_prefixed_config_headers_are_rejected() {
    for name in [
        "walle-epoch",
        "Walle-Partition",
        "walle-pipeline",
        "walle-x",
    ] {
        let cfg: WebhookConfig = serde_json::from_value(
            json!({ "url": "http://localhost:1", "headers": { name: "1" } }),
        )
        .unwrap();
        let err = match WebhookSink::new(cfg) {
            Ok(_) => panic!("{name} accepted"),
            Err(e) => e,
        };
        assert_eq!(err.class, ErrorClass::Fatal);
        assert!(err.message.contains(name), "{}", err.message);
        assert!(
            WebhookSinkFactory
                .build(json!({ "url": "http://localhost:1", "headers": { name: "1" } }))
                .is_err()
        );
    }
}

/// The names a route cannot set are refused in the sink config too, at startup: walle sets them
/// (a configured `content-length` would collide with the fenced body's exact length).
#[test]
fn headers_walle_sets_are_rejected_in_the_config() {
    for name in [
        "content-length",
        "Transfer-Encoding",
        "Connection",
        "idempotency-key",
        "traceparent",
        "Content-Type",
    ] {
        let config = json!({ "url": "http://localhost:1", "headers": { name: "1" } });
        let err = match WebhookSinkFactory.build(config) {
            Ok(_) => panic!("{name} accepted"),
            Err(e) => e,
        };
        assert_eq!(err.class, ErrorClass::Fatal);
        assert!(err.message.contains(name), "{}", err.message);
    }
    // Other headers stay allowed.
    assert!(
        WebhookSinkFactory
            .build(json!({ "url": "http://localhost:1", "headers": { "authorization": "x" } }))
            .is_ok()
    );
}

/// Valid for the first `n` checks, invalid after; counts the checks.
struct ValidFor(usize, std::sync::atomic::AtomicUsize);

impl ValidFor {
    fn new(n: usize) -> Self {
        Self(n, std::sync::atomic::AtomicUsize::new(0))
    }
}

impl DeliveryFence for ValidFor {
    fn is_valid(&self) -> bool {
        self.1.fetch_add(1, Ordering::SeqCst) < self.0
    }
}

/// A request that cannot be built stays `Fatal` even when the fence turned invalid meanwhile:
/// only a failed send is attributed to the lost fence.
#[tokio::test]
async fn builder_error_stays_fatal_under_an_invalid_fence() {
    let server = server_with(200).await;
    let sink = sink_for(&server.uri());
    // Valid for the check before the request is built, invalid after.
    let fence = ValidFor::new(1);
    let outcome = sink
        .deliver_fenced(
            &[change("s", 0, 1)],
            Delivery {
                // Not a valid header value: the request cannot be built.
                pipeline: "bad\npipeline",
                partition: PARTITION,
                epoch: EPOCH,
                offsets: &[0],
                fence: &fence,
            },
        )
        .await;
    let e = outcome[0].as_ref().unwrap_err();
    assert_eq!(e.class, ErrorClass::Fatal, "{e:?}");
    assert!(server.received_requests().await.unwrap().is_empty());
}

/// About 250 KB of JSON, the size of a chaos-test batch: four 64 KiB chunks.
fn chaos_sized_batch() -> Vec<Change> {
    (0..250).map(|lsn| big_change(lsn, 600)).collect()
}

/// The documented residual, pinned: the fence is checked before each chunk, so a loss before the
/// last chunk aborts the request, but once every chunk was approved the request completes even
/// if the fence turns invalid right after (it is handed to the HTTP stack). The aborted request
/// may reach the receiver as a connection with no bytes at all: hyper writes only when the body
/// stream yields, so approvals answered at once leave the head and every approved chunk in its
/// buffer when the refused chunk aborts the connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fence_lost_before_the_last_chunk_aborts_after_it_completes() {
    let batch = chaos_sized_batch();
    let offsets: Vec<u64> = (0..batch.len() as u64).collect();
    let deliver = |sink: WebhookSink, fence: Arc<dyn DeliveryFence>| {
        let (batch, offsets) = (batch.clone(), offsets.clone());
        async move {
            let delivery = Delivery {
                pipeline: "p",
                partition: PARTITION,
                epoch: EPOCH,
                offsets: &offsets,
                fence: &*fence,
            };
            sink.deliver_fenced(&batch, delivery).await
        }
    };

    // The body's size, hence its chunks.
    let server = RawServer::start(false).await;
    let outcome = deliver(sink_for(&server.url), Arc::new(AlwaysValid)).await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    let length = server.finished(1).await[0].body.len();
    assert!(
        (200_000..=262_144).contains(&length),
        "a chaos-sized body of 4 chunks: {length}"
    );
    let chunks = length.div_ceil(64 * 1024);
    assert_eq!(chunks, 4);

    // One check before the request, then one per chunk: refused at the last chunk.
    let server = RawServer::start(false).await;
    let outcome = deliver(sink_for(&server.url), Arc::new(ValidFor::new(chunks))).await;
    assert_all_retryable(&outcome, batch.len());
    let received = server.finished(1).await;
    assert!(!received[0].complete, "aborted before the last chunk");

    // Every chunk approved, then the fence is lost: the request completes and the batch is Ok.
    let server = RawServer::start(false).await;
    let outcome = deliver(sink_for(&server.url), Arc::new(ValidFor::new(1 + chunks))).await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    let received = server.finished(1).await;
    assert!(
        received[0].complete,
        "completes once every chunk was approved"
    );
}

#[derive(Default)]
struct Handback(Mutex<Vec<(u32, u64, String)>>);

impl LeaseHandback for Handback {
    fn release(&self, _name: &LeaseName, _epoch: u64) {}
    fn relinquish(&self, name: &LeaseName, epoch: u64, reason: &str) {
        let LeaseName::Partition { partition, .. } = name else {
            panic!("not a partition lease: {name:?}");
        };
        self.0
            .lock()
            .unwrap()
            .push((*partition, epoch, reason.to_owned()));
    }
}

/// The plan 12a zombie, in-process: a leased worker delivers a large batch through the real
/// webhook sink; the receiver stops reading mid-body; the partition's lease expires while the
/// write is blocked; the worker stops the partition as lost; the receiver reads again. It must
/// never receive a complete request for that batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leased_worker_never_completes_a_delivery_after_losing_its_lease() {
    const PIPELINE: &str = "p";
    const TTL: Duration = Duration::from_secs(6);
    let server = RawServer::start(true).await;

    let log = Arc::new(MemoryLog::new(4));
    let writer = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    log.append(&writer, PARTITION, big_batch()).await.unwrap();

    let clock = Arc::new(ManualClock::new());
    let name = LeaseName::Partition {
        pipeline: PIPELINE.into(),
        partition: PARTITION,
    };
    let guard_clock: Arc<dyn GuardClock> = clock.clone();
    let (control, guard) = LeaseGuard::issue(name, EPOCH, guard_clock.now() + TTL, guard_clock);
    // No renewals: the guard expires at its deadline.
    drop(control);
    let guards = watch::channel(BTreeMap::from([(PARTITION.to_string(), guard)])).0;
    let handback = Arc::new(Handback::default());
    let config = WorkerConfig {
        assignment: Assignment::Leased {
            member: "w1".into(),
            guards: guards.subscribe(),
            handback: handback.clone(),
        },
        per_message_outcome: WebhookSinkFactory.capabilities().per_message_outcome,
        sink_kind: "webhook".into(),
        ..WorkerConfig::new(
            PIPELINE,
            ConsumerGroup(PIPELINE.into()),
            ConsumerLease {
                member: "w1".into(),
                epoch: 1,
            },
            vec![PARTITION],
        )
    };
    let worker = Worker::new(
        log.clone(),
        Arc::new(MemoryParking::fenced_by(log.clone())),
        Arc::new(MemorySchemaRegistry::new()),
        Arc::new(sink_for(&server.url)),
        config,
    );
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let token = shutdown.clone();
        async move { worker.run(token).await }
    });

    server.wait_paused().await;
    tokio::time::sleep(STALL).await;
    // The lease expires while the body write is blocked.
    clock.advance(TTL * 2);
    let deadline = tokio::time::Instant::now() + WAIT;
    while handback.0.lock().unwrap().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the worker did not stop the partition as lost"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    server.resume();

    let received = server.finished(1).await;
    // Let anything still in flight land before judging.
    tokio::time::sleep(STALL).await;
    let received_now = server.received.lock().unwrap().clone();
    assert_eq!(received_now.len(), received.len(), "no further request");
    assert!(
        received.iter().all(|r| !r.complete),
        "the receiver got a complete request after the lease was lost: {:?}",
        received
            .iter()
            .map(|r| (r.complete, r.body.len()))
            .collect::<Vec<_>>()
    );
    let relinquished = handback.0.lock().unwrap().clone();
    assert_eq!(relinquished.len(), 1, "{relinquished:?}");
    let (partition, epoch, reason) = &relinquished[0];
    assert_eq!((*partition, *epoch), (PARTITION, EPOCH));
    assert!(reason.contains("lost"), "{reason}");
    // The claim joined the group at the log start (offset 0) before delivering; since the batch
    // was never delivered, the committed offset never moved past it.
    let committed = log
        .committed(&ConsumerGroup(PIPELINE.into()), PARTITION)
        .await
        .unwrap();
    assert_eq!(
        committed,
        Some(Offset(0)),
        "only the join is committed, nothing delivered"
    );

    shutdown.cancel();
    let _ = tokio::time::timeout(WAIT, run)
        .await
        .expect("the worker stops");
}

fn replayed(mut c: Change) -> Change {
    c.replay = Some(Arc::new(walle_core::replay::ReplayMark {
        id: walle_core::replay::ReplayId("rp-7".into()),
        epoch: 5,
    }));
    c
}

/// The header names of each request of one delivery, in wire order, and the values of the walle
/// ones.
async fn wire_headers(batch: &[Change], fenced: bool) -> Vec<(Vec<String>, Vec<String>)> {
    let server = RawServer::start(false).await;
    let sink = sink_for(&server.url);
    let offsets: Vec<u64> = (0..batch.len() as u64).collect();
    let outcome = if fenced {
        let delivery = Delivery {
            pipeline: "p",
            partition: PARTITION,
            epoch: EPOCH,
            offsets: &offsets,
            fence: &AlwaysValid,
        };
        sink.deliver_fenced(batch, delivery).await
    } else {
        sink.deliver(batch).await
    };
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    server
        .finished(1)
        .await
        .iter()
        .map(|r| {
            let lines = r.head.lines().skip(1).filter_map(|l| l.split_once(": "));
            let names = lines.clone().map(|(n, _)| n.to_owned()).collect();
            let walle = lines
                .filter(|(n, _)| n.starts_with("walle-"))
                .map(|(n, v)| format!("{n}={v}"))
                .collect();
            (names, walle)
        })
        .collect()
}

/// One change per request and a batch get the same headers: the webhook never sends a change's
/// own idempotency key as a header, so `walle-replay-of` is in the payload only.
#[tokio::test]
async fn replay_headers_never_carry_walle_epoch() {
    let one = vec![replayed(change("s", 0, 1))];
    let many = vec![replayed(change("s", 0, 1)), replayed(change("s", 1, 2))];
    for batch in [one, many] {
        let fenced = wire_headers(&batch, true).await;
        assert_eq!(
            fenced[0].0,
            [
                "idempotency-key",
                "content-type",
                "walle-pipeline",
                "walle-partition",
                "walle-replay-id",
                "walle-replay-epoch",
                "content-length",
                "accept",
                "host",
            ]
        );
        assert_eq!(
            fenced[0].1,
            [
                "walle-pipeline=p",
                "walle-partition=3",
                "walle-replay-id=rp-7",
                "walle-replay-epoch=5",
            ]
        );
        let plain = wire_headers(&batch, false).await;
        assert_eq!(plain[0].1, ["walle-replay-id=rp-7", "walle-replay-epoch=5"]);
    }
}

/// A live delivery's headers, names and order.
#[tokio::test]
async fn live_headers_are_unchanged() {
    let batch = vec![change("s", 0, 1)];
    let fenced = wire_headers(&batch, true).await;
    assert_eq!(
        fenced[0].0,
        [
            "idempotency-key",
            "content-type",
            "walle-pipeline",
            "walle-partition",
            "walle-epoch",
            "content-length",
            "accept",
            "host",
        ]
    );
    assert_eq!(
        fenced[0].1,
        ["walle-pipeline=p", "walle-partition=3", "walle-epoch=7"]
    );
    assert!(wire_headers(&batch, false).await[0].1.is_empty());
}

/// A request's headers speak for all of its changes, so a live change and a replayed one never
/// share a POST.
#[tokio::test]
async fn a_replayed_change_never_shares_a_live_request() {
    let server = server_with(200).await;
    let sink = sink_for(&server.uri());
    let batch = vec![change("s", 0, 1), replayed(change("s", 1, 2))];
    let delivery = Delivery {
        pipeline: "p",
        partition: PARTITION,
        epoch: EPOCH,
        offsets: &[5, 6],
        fence: &AlwaysValid,
    };
    let outcome = sink.deliver_fenced(&batch, delivery).await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].headers["walle-epoch"], "7");
    assert!(requests[0].headers.get("walle-replay-id").is_none());
    assert_eq!(requests[1].headers["walle-replay-id"], "rp-7");
    assert!(requests[1].headers.get("walle-epoch").is_none());
}

/// A route cannot set a replay header (any case).
#[tokio::test]
async fn route_headers_cannot_set_replay_names() {
    let server = server_with(200).await;
    let sink = sink_for(&server.uri());
    for name in ["walle-replay-id", "Walle-Replay-Epoch", "WALLE-REPLAY-OF"] {
        let c = replayed(routed(change("s", 0, 1), "/a", &[(name, "x")]));
        let outcome = sink.deliver(&[c]).await;
        let e = outcome[0].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        assert!(e.message.contains("is set by walle"), "{}", e.message);
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
