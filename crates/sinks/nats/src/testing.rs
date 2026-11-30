//! Stream, read and connect helpers for integration tests (feature `testing`). They panic on
//! failure. walle itself never creates, alters or purges a stream.

use std::time::Duration;

use async_nats::HeaderMap;
use async_nats::jetstream::{self, stream};
use bytes::Bytes;

pub use crate::atomic::{AtomicAck, AtomicError, AtomicMsg, BATCH_HEADER_OVERHEAD, MAX_BATCH};
pub use crate::conn::Connected;

/// `publish_atomic`: `msgs` as one JetStream atomic batch, all within `timeout`.
pub async fn publish_atomic(
    client: &async_nats::Client,
    msgs: Vec<AtomicMsg>,
    timeout: Duration,
) -> Result<AtomicAck, AtomicError> {
    crate::atomic::publish_atomic(client, msgs, timeout).await
}

/// The first `n` messages of an atomic batch, without the commit, as a writer that dies
/// mid-batch would. Ends in `AtomicError::Unknown`.
pub async fn publish_atomic_stopping_after(
    client: &async_nats::Client,
    msgs: Vec<AtomicMsg>,
    timeout: Duration,
    n: usize,
) -> Result<AtomicAck, AtomicError> {
    crate::atomic::publish_atomic_with(client, msgs, timeout, Some(n)).await
}

/// The stream settings a test varies; the rest are the server's defaults.
#[derive(Clone, Debug)]
pub struct StreamOpts {
    /// `Duration::ZERO` keeps the server default (2 min).
    pub duplicate_window: Duration,
    /// `discard: new` instead of `old`.
    pub discard_new: bool,
    /// `-1` for no limit.
    pub max_msgs: i64,
    /// `-1` for no limit.
    pub max_msg_size: i32,
    pub allow_atomic: bool,
}

impl Default for StreamOpts {
    fn default() -> Self {
        Self {
            duplicate_window: Duration::ZERO,
            discard_new: false,
            max_msgs: -1,
            max_msg_size: -1,
            allow_atomic: false,
        }
    }
}

/// Create stream `name` binding `subjects`.
pub async fn create_stream(
    js: &jetstream::Context,
    name: &str,
    subjects: &[&str],
    opts: StreamOpts,
) {
    js.create_stream(stream::Config {
        name: name.to_owned(),
        subjects: subjects.iter().map(|s| (*s).to_owned()).collect(),
        duplicate_window: opts.duplicate_window,
        discard: if opts.discard_new {
            stream::DiscardPolicy::New
        } else {
            stream::DiscardPolicy::Old
        },
        max_messages: opts.max_msgs,
        max_message_size: opts.max_msg_size,
        allow_atomic_publish: opts.allow_atomic,
        ..Default::default()
    })
    .await
    .unwrap_or_else(|e| panic!("create stream {name}: {e}"));
}

/// One message of a stream.
#[derive(Clone, Debug)]
pub struct StoredMessage {
    pub subject: String,
    pub headers: HeaderMap,
    pub payload: Bytes,
    pub seq: u64,
}

impl StoredMessage {
    /// The value of header `name`, if present.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(|v| v.as_str())
    }
}

/// Every message of `stream`, in sequence order.
pub async fn read_all(js: &jetstream::Context, stream: &str) -> Vec<StoredMessage> {
    let mut handle = js
        .get_stream(stream)
        .await
        .unwrap_or_else(|e| panic!("get stream {stream}: {e}"));
    let state = handle
        .info()
        .await
        .unwrap_or_else(|e| panic!("stream info {stream}: {e}"))
        .state
        .clone();
    if state.messages == 0 {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(state.messages as usize);
    for seq in state.first_sequence..=state.last_sequence {
        // A deleted sequence (a gap) reads as an error; skip it.
        if let Ok(m) = handle.get_raw_message(seq).await {
            out.push(StoredMessage {
                subject: m.subject.to_string(),
                headers: m.headers,
                payload: m.payload,
                seq: m.sequence,
            });
        }
    }
    out
}

/// A plain connection to `url`, with a JetStream context like the sink's.
pub async fn connect(url: &str) -> Connected {
    let client = async_nats::connect(url)
        .await
        .unwrap_or_else(|e| panic!("connect to {url}: {e}"));
    let js = crate::conn::context(client.clone(), Duration::from_secs(10), 1024);
    Connected { client, js }
}
