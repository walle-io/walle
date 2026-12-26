//! The `at_most_once` and `at_least_once` sink and its factory.
//!
//! A batch goes out in waves ([`deliver_in_waves`]): wave *n* holds the *n*-th change of each
//! key, so a key never has two changes in flight. A wave is cut into pipelines of at most
//! `max_pipeline` `XADD`s, sent one at a time; each `XADD` has its own reply, so each change its
//! own outcome. In Cluster mode a pipeline is split by hash slot (redis-rs sends a pipeline to one
//! node and refuses one that spans slots), and the per-slot pipelines go out together.

use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use redis::cluster_routing::{Route, SlotAddr};
use redis::{ErrorKind, RedisError, Value};
use walle_core::sink::waves::{FENCE_LOST_NOT_SENT, WaveLimits, WaveSender, deliver_in_waves};
use walle_core::sink::{
    BatchOutcome, Delivery, DeliveryFence, DeliveryGuarantee, ErrorClass, Fencing, Sink,
    SinkCapabilities, SinkError, SinkFactory,
};
use walle_core::template::NameTemplate;
use walle_core::{Change, RouteField, RouteKind};
use walle_telemetry::trace::current_traceparent;

use crate::config::{RedisConfig, WaitAof};
use crate::conn::{Conn, LazyConn, check_tls_files};
use crate::entry::{Entry, encode, xadd_cmd};
use crate::redact::scrub_text;

/// The sink kind.
const KIND: &str = "redis";
/// What an operator must fix (permissions, credentials, persistence) and lost connections are
/// logged at ERROR at most this often per sink.
const ERROR_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// Whether an error stops the rest of the delivery: its later pipelines are not sent and their
/// changes are `Retryable`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Halt {
    /// Only the command (or pipeline) that failed is affected.
    Continue,
    /// The connection or the credentials are at fault: the next pipeline would fail the same
    /// way, or land after a gap.
    Batch,
}

/// The class of `e` and whether it stops the delivery:
///
/// - `WRONGTYPE` (the key is not a stream): `Fatal`, that change only;
/// - `NOPERM`, `NOAUTH`, `WRONGPASS`, a refused `AUTH`: `Retryable`, and the delivery stops;
/// - I/O errors and timeouts, an unparsable reply, no connection to a Cluster node: `Retryable`,
///   and the delivery stops (the connection is gone, or out of step);
/// - anything else (`OOM`, `READONLY`, `LOADING`, `BUSY`, `MASTERDOWN`, `TRYAGAIN`,
///   `CLUSTERDOWN`, `MOVED`/`ASK` left after the client's redirects, other errors): `Retryable`.
pub(crate) fn classify(e: &RedisError) -> (ErrorClass, Halt) {
    match e.kind() {
        ErrorKind::Io
        | ErrorKind::Parse
        | ErrorKind::ClusterConnectionNotFound
        | ErrorKind::AuthenticationFailed => return (ErrorClass::Retryable, Halt::Batch),
        _ => {}
    }
    match e.code() {
        Some("WRONGTYPE") => (ErrorClass::Fatal, Halt::Continue),
        Some("NOPERM" | "NOAUTH" | "WRONGPASS") => (ErrorClass::Retryable, Halt::Batch),
        _ => (ErrorClass::Retryable, Halt::Continue),
    }
}

/// `e` as text: a server error as `CODE detail` (as the server sent it), else redis-rs's text.
fn describe(e: &RedisError) -> String {
    match e.code() {
        Some(code) => match e.detail() {
            Some(detail) => format!("{code} {detail}"),
            None => code.to_owned(),
        },
        None => e.to_string(),
    }
}

/// Appends each change to a Redis stream (see the module docs).
pub struct RedisSink {
    conn: LazyConn,
    template: NameTemplate,
    cluster: bool,
    max_len: Option<u64>,
    max_pipeline: usize,
    wait_aof: Option<WaitAof>,
    /// Passwords (from `auth` and the URLs, raw and decoded), removed from every message.
    secrets: Vec<String>,
    /// When an error was last logged at ERROR.
    error_logged: Mutex<Option<Instant>>,
}

impl RedisSink {
    /// Validate `config` and parse the stream template. Invalid config, and a TLS file that
    /// exists but holds no usable PEM, are `Fatal`. No server is contacted: the first delivery
    /// connects.
    pub fn new(config: RedisConfig) -> Result<RedisSink, SinkError> {
        config.validate()?;
        check_tls_files(config.tls.as_ref())?;
        let template = NameTemplate::parse(&config.stream)?;
        Ok(RedisSink {
            secrets: secrets(&config),
            template,
            cluster: config.cluster,
            max_len: config.max_len,
            max_pipeline: config.max_pipeline,
            wait_aof: config.wait_aof.clone(),
            conn: LazyConn::new(config),
            error_logged: Mutex::new(None),
        })
    }

    /// `text` without URL credentials or any configured password.
    pub(crate) fn scrub(&self, text: &str) -> String {
        scrub_text(&self.secrets, text)
    }

    /// Log `message` at ERROR, at most once per [`ERROR_LOG_INTERVAL`].
    fn log_error(&self, message: &str) {
        let mut last = self
            .error_logged
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if last.is_none_or(|at| at.elapsed() >= ERROR_LOG_INTERVAL) {
            *last = Some(Instant::now());
            tracing::error!("{message}");
        }
    }

    async fn deliver_inner(
        &self,
        batch: &[Change],
        delivery: Option<Delivery<'_>>,
    ) -> BatchOutcome {
        if batch.is_empty() {
            return Vec::new();
        }
        let conn = match self.conn.get().await {
            Ok(conn) => conn,
            Err(e) => {
                let message = self.scrub(&e.message);
                self.log_error(&message);
                return vec![Err(SinkError::retryable(message)); batch.len()];
            }
        };
        // The connection is in hand before the first fence check; each pipeline checks the
        // fence again right before it goes out (see `Sender::send_pipeline`).
        let sender = Sender {
            replies: Replies::new(self),
            conn,
            traceparent: current_traceparent(),
        };
        let limits = WaveLimits {
            max_entries: self.max_pipeline,
            max_request_bytes: usize::MAX,
            max_in_flight: 1,
        };
        deliver_in_waves(&sender, batch, limits, delivery).await
    }
}

/// The passwords in `config`: `auth.password`, and each URL's password as written and decoded.
pub(crate) fn secrets(config: &RedisConfig) -> Vec<String> {
    let mut secrets: Vec<String> = Vec::new();
    if let Some(auth) = &config.auth {
        secrets.push(auth.password.clone());
    }
    for raw in config.urls() {
        if let Some(pw) = url::Url::parse(raw)
            .ok()
            .and_then(|u| u.password().map(str::to_owned))
        {
            secrets.push(percent_decode(&pw));
            secrets.push(pw);
        }
    }
    secrets.retain(|s| !s.is_empty());
    secrets.sort();
    secrets.dedup();
    // Longest first, so a password that contains another is removed whole.
    secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
    secrets
}

/// `s` with `%XX` escapes decoded (invalid UTF-8 replaced).
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(hex) = s.get(i + 1..i + 3)
            && let Ok(b) = u8::from_str_radix(hex, 16)
        {
            out.push(b);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[async_trait]
impl Sink for RedisSink {
    fn kind(&self) -> &'static str {
        KIND
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.deliver_inner(batch, None).await
    }

    /// Like `deliver`, but every entry carries `walle-pipeline`, `walle-partition`,
    /// `walle-epoch` and its `offset`, and the fence is checked before each pipeline: once it is
    /// invalid, nothing more is sent and the rest is `Retryable`. A replayed change carries the
    /// replay headers in place of `walle-epoch`.
    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        self.deliver_inner(batch, Some(delivery)).await
    }
}

/// The wave sender of one delivery.
struct Sender<'a> {
    replies: Replies<'a>,
    conn: Conn,
    traceparent: Option<String>,
}

/// The results of one delivery's pipelines, from their replies, and whether the delivery
/// stopped. Holds no connection, so the mapping is testable without a server.
struct Replies<'a> {
    sink: &'a RedisSink,
    /// Why the delivery stopped, once a pipeline failed in a way that stops it ([`Halt::Batch`]).
    halted: Mutex<Option<String>>,
}

/// One result per entry of a pipeline, by batch index.
type Results = Vec<(usize, Result<(), SinkError>)>;

fn all(indexes: &[usize], e: &SinkError) -> Results {
    indexes.iter().map(|&i| (i, Err(e.clone()))).collect()
}

impl<'a> Replies<'a> {
    fn new(sink: &'a RedisSink) -> Self {
        Self {
            sink,
            halted: Mutex::new(None),
        }
    }

    fn halt(&self, reason: &str) {
        let mut halted = self.halted.lock().unwrap_or_else(PoisonError::into_inner);
        halted.get_or_insert_with(|| reason.to_owned());
    }

    fn halted(&self) -> Option<String> {
        self.halted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The error a failed command reports, after logging what an operator must fix and
    /// stopping the delivery if `e` calls for it.
    fn command_error(&self, what: &str, e: &RedisError) -> SinkError {
        let (class, halt) = classify(e);
        let message = self.sink.scrub(&format!("redis {what}: {}", describe(e)));
        if halt == Halt::Batch {
            self.sink.log_error(&message);
            self.halt(&message);
        }
        SinkError {
            class,
            message,
            status: None,
        }
    }

    /// Map the `reply` to the pipeline of `indexes` (one `XADD` each, then `WAITAOF` when
    /// configured) to one result per entry. The flag is `true` when the connection must be
    /// dropped: it failed, or its replies are out of step with the commands (a reply count that
    /// does not match). Either stops the delivery.
    fn settle(&self, indexes: &[usize], reply: redis::RedisResult<Vec<Value>>) -> (Results, bool) {
        let wait = self.sink.wait_aof.as_ref();
        let expected = indexes.len() + usize::from(wait.is_some());
        let replies = match reply {
            Ok(replies) if replies.len() == expected => replies,
            Ok(replies) => {
                let message = format!(
                    "redis: the pipeline returned {} replies for {expected} commands; the \
                     connection is out of step and is dropped",
                    replies.len()
                );
                self.sink.log_error(&message);
                self.halt(&message);
                return (all(indexes, &SinkError::retryable(message)), true);
            }
            Err(e) => {
                let reset = classify(&e).1 == Halt::Batch;
                return (all(indexes, &self.command_error("pipeline", &e)), reset);
            }
        };
        let mut replies = replies.into_iter();
        let xadds: Vec<Value> = replies.by_ref().take(indexes.len()).collect();
        // A `WAITAOF` that confirms fewer than asked makes every appended entry `Retryable`.
        let persisted = match (wait, replies.next()) {
            (Some(w), Some(reply)) => self.wait_aof_result(w, reply),
            _ => Ok(()),
        };
        let results = indexes
            .iter()
            .zip(xadds)
            .map(|(&i, reply)| {
                let result = match reply {
                    Value::ServerError(e) => Err(self.command_error("XADD", &e.into())),
                    _ => persisted.clone(),
                };
                (i, result)
            })
            .collect();
        (results, false)
    }

    /// `Ok` when the `WAITAOF` `reply` confirms at least what `w` asks for. Otherwise the error
    /// for the pipeline's appended entries, and the delivery stops: the next pipeline would most
    /// likely append and fall short the same way, adding copies to redeliver.
    fn wait_aof_result(&self, w: &WaitAof, reply: Value) -> Result<(), SinkError> {
        let message = match reply {
            Value::Array(counts) => match counts.as_slice() {
                [Value::Int(local), Value::Int(replicas)]
                    if *local >= i64::from(w.local) && *replicas >= i64::from(w.replicas) =>
                {
                    return Ok(());
                }
                [Value::Int(local), Value::Int(replicas)] => format!(
                    "redis WAITAOF confirmed {local} local and {replicas} replica fsyncs within \
                     {} ms, fewer than the {} and {} asked; the entries are appended but not \
                     known to be persisted",
                    w.timeout_ms,
                    u8::from(w.local),
                    w.replicas
                ),
                _ => format!("redis WAITAOF: unexpected reply {counts:?}"),
            },
            Value::ServerError(e) => format!("redis WAITAOF: {}", describe(&e.into())),
            other => format!("redis WAITAOF: unexpected reply {other:?}"),
        };
        let message = self.sink.scrub(&message);
        self.sink.log_error(&message);
        self.halt(&message);
        Err(SinkError::retryable(message))
    }
}

impl Sender<'_> {
    /// Send one pipeline of `XADD`s (all of one hash slot in Cluster mode), then `WAITAOF` when
    /// configured, and map the replies to one result per entry.
    async fn send_pipeline(
        &self,
        group: Vec<(usize, Entry)>,
        fence: Option<&dyn DeliveryFence>,
    ) -> Results {
        let indexes: Vec<usize> = group.iter().map(|(i, _)| *i).collect();
        let mut pipe = redis::pipe();
        // Non-atomic, one reply per command, errors included.
        pipe.ignore_errors();
        for (_, entry) in &group {
            pipe.add_command(xadd_cmd(entry, self.replies.sink.max_len));
        }
        if let Some(w) = &self.replies.sink.wait_aof {
            pipe.cmd("WAITAOF")
                .arg(u8::from(w.local))
                .arg(w.replicas)
                .arg(w.timeout_ms);
        }
        // Checked again immediately before the pipeline is handed to redis-rs (the engine's check
        // came before this request was built). What remains is a wait inside redis-rs: a
        // standalone connection with a reconnect in progress (see `conn.rs`).
        if fence.is_some_and(|f| !f.is_valid()) {
            return all(&indexes, &SinkError::retryable(FENCE_LOST_NOT_SENT));
        }
        let (results, reset) = self
            .replies
            .settle(&indexes, self.conn.query_pipeline(&pipe).await);
        if reset {
            self.replies.sink.conn.reset().await;
        }
        results
    }
}

impl WaveSender for Sender<'_> {
    type Entry = Entry;

    fn entry(
        &self,
        _index: usize,
        change: &Change,
        fencing: Option<Fencing<'_>>,
    ) -> Result<Entry, SinkError> {
        encode(
            &self.replies.sink.template,
            change,
            fencing,
            self.traceparent.as_deref(),
        )
    }

    /// Pipelines are bounded by entry count only.
    fn entry_bytes(&self, _entry: &Entry) -> usize {
        0
    }

    /// Each pipeline re-checks `fence` immediately before it goes to redis-rs, which retries
    /// nothing (no Cluster request retries, no connection-manager resends; see `conn.rs`).
    async fn send(
        &self,
        request: Vec<(usize, Entry)>,
        fence: Option<&dyn DeliveryFence>,
    ) -> Results {
        if let Some(reason) = self.replies.halted() {
            let e = SinkError::retryable(format!("not sent: an earlier pipeline failed: {reason}"));
            let indexes: Vec<usize> = request.iter().map(|(i, _)| *i).collect();
            return all(&indexes, &e);
        }
        let groups = if self.replies.sink.cluster {
            by_slot(request)
        } else {
            vec![request]
        };
        futures::future::join_all(groups.into_iter().map(|g| self.send_pipeline(g, fence)))
            .await
            .into_iter()
            .flatten()
            .collect()
    }
}

/// `request` grouped by the hash slot of each entry's stream, in order of first appearance.
fn by_slot(request: Vec<(usize, Entry)>) -> Vec<Vec<(usize, Entry)>> {
    let mut groups: Vec<(Route, Vec<(usize, Entry)>)> = Vec::new();
    for (index, entry) in request {
        let route = Route::with_key(entry.stream.as_bytes(), SlotAddr::Master);
        match groups.iter_mut().find(|(r, _)| *r == route) {
            Some((_, entries)) => entries.push((index, entry)),
            None => groups.push((route, vec![(index, entry)])),
        }
    }
    groups.into_iter().map(|(_, entries)| entries).collect()
}

/// Builds [`RedisSink`]s from `sink.config` of `kind: redis`.
#[derive(Debug, Default)]
pub struct RedisSinkFactory;

impl SinkFactory for RedisSinkFactory {
    fn kind(&self) -> &'static str {
        KIND
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            guarantees: &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce,
            ],
            per_message_outcome: true,
        }
    }

    fn config_schema(&self, generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        generator.subschema_for::<RedisConfig>()
    }

    fn address_fields(&self) -> &'static [&'static str] {
        &["stream"]
    }

    fn route_fields(&self) -> &'static [RouteField] {
        &[
            RouteField {
                name: "stream",
                kind: RouteKind::Text,
            },
            RouteField {
                name: "fields",
                kind: RouteKind::Map,
            },
        ]
    }

    fn check(
        &self,
        target: walle_core::sink::SinkCheck<'_>,
    ) -> Option<futures::future::BoxFuture<'static, Vec<walle_core::preflight::Finding>>> {
        Some(Box::pin(crate::check::check(crate::check::Target::new(
            target,
        ))))
    }

    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        Ok(Box::new(RedisSink::new(RedisConfig::from_value(config)?)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::{ErrorKind, RedisError, ServerErrorKind, Value};
    use walle_core::sink::{DeliveryGuarantee, ErrorClass, Sink, SinkFactory};
    use walle_core::{Change, RouteKind};
    use walle_testkit::change;

    /// The error a server reply `-{line}` parses to.
    fn server(line: &str) -> RedisError {
        match redis::parse_redis_value(format!("-{line}\r\n").as_bytes()).unwrap() {
            Value::ServerError(e) => e.into(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn classify_follows_table() {
        use ErrorClass::{Fatal, Retryable};
        use Halt::{Batch, Continue};
        // Parsed server replies.
        for (line, expected) in [
            (
                "WRONGTYPE Operation against a key holding the wrong kind of value",
                (Fatal, Continue),
            ),
            (
                "NOPERM User walle has no permissions to access the 'x' key",
                (Retryable, Batch),
            ),
            ("NOAUTH Authentication required.", (Retryable, Batch)),
            (
                "WRONGPASS invalid username-password pair or user is disabled.",
                (Retryable, Batch),
            ),
            (
                "OOM command not allowed when used memory > 'maxmemory'.",
                (Retryable, Continue),
            ),
            (
                "READONLY You can't write against a read only replica.",
                (Retryable, Continue),
            ),
            (
                "LOADING Redis is loading the dataset in memory",
                (Retryable, Continue),
            ),
            (
                "BUSY Redis is busy running a script.",
                (Retryable, Continue),
            ),
            ("MASTERDOWN Link with MASTER is down", (Retryable, Continue)),
            (
                "TRYAGAIN Multiple keys request during rehashing",
                (Retryable, Continue),
            ),
            ("CLUSTERDOWN The cluster is down", (Retryable, Continue)),
            ("MOVED 3999 127.0.0.1:6381", (Retryable, Continue)),
            ("ASK 3999 127.0.0.1:6381", (Retryable, Continue)),
            ("ERR something else", (Retryable, Continue)),
        ] {
            assert_eq!(classify(&server(line)), expected, "{line}");
        }
        // Errors built by the client.
        for (kind, expected) in [
            (ErrorKind::Io, (Retryable, Batch)),
            (ErrorKind::Parse, (Retryable, Batch)),
            (ErrorKind::ClusterConnectionNotFound, (Retryable, Batch)),
            (ErrorKind::AuthenticationFailed, (Retryable, Batch)),
            (
                ErrorKind::Server(ServerErrorKind::NoPerm),
                (Retryable, Batch),
            ),
            (
                ErrorKind::Server(ServerErrorKind::ReadOnly),
                (Retryable, Continue),
            ),
            (
                ErrorKind::Server(ServerErrorKind::BusyLoading),
                (Retryable, Continue),
            ),
            (
                ErrorKind::Server(ServerErrorKind::ClusterDown),
                (Retryable, Continue),
            ),
            (
                ErrorKind::Server(ServerErrorKind::Moved),
                (Retryable, Continue),
            ),
            (ErrorKind::Client, (Retryable, Continue)),
        ] {
            let e = RedisError::from((kind, "test", "detail".to_owned()));
            assert_eq!(classify(&e), expected, "{kind:?}");
        }
        // A response timeout is an I/O error.
        let timeout = RedisError::from(std::io::Error::from(std::io::ErrorKind::TimedOut));
        assert_eq!(classify(&timeout), (Retryable, Batch));
    }

    #[test]
    fn factory_declares_capabilities() {
        let factory = RedisSinkFactory;
        assert_eq!(factory.kind(), "redis");
        let caps = factory.capabilities();
        assert_eq!(
            caps.guarantees,
            &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce
            ]
        );
        assert!(caps.per_message_outcome);
        let fields: Vec<(&str, RouteKind)> = factory
            .route_fields()
            .iter()
            .map(|f| (f.name, f.kind))
            .collect();
        assert_eq!(
            fields,
            vec![("stream", RouteKind::Text), ("fields", RouteKind::Map)]
        );
        assert!(
            factory
                .build_transactional("p", serde_json::json!({}))
                .is_none()
        );
    }

    #[test]
    fn build_needs_no_server() {
        let factory = RedisSinkFactory;
        let sink = factory
            .build(serde_json::json!({"url": "redis://127.0.0.1:1", "stream": "s:{table}"}))
            .expect("built without a server");
        assert_eq!(sink.kind(), "redis");
        for bad in [
            serde_json::json!({"url": "redis://127.0.0.1:1", "stream": "s:{nope}"}),
            serde_json::json!({"url": "redis://127.0.0.1:1", "stream": "s", "bogus": 1}),
            serde_json::json!({"url": "rediss://127.0.0.1:1", "stream": "s",
                "tls": {"ca_file": concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml")}}),
        ] {
            let err = factory.build(bad.clone()).err().expect("invalid");
            assert_eq!(err.class, ErrorClass::Fatal, "{bad}: {}", err.message);
        }
    }

    #[tokio::test]
    async fn unreachable_server_is_retryable_and_tried_again() {
        let sink = RedisSink::new(
            RedisConfig::from_value(serde_json::json!({
                "url": "redis://walle:secret-pw@127.0.0.1:1",
                "stream": "s",
                "connect_timeout_ms": 300,
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(sink.deliver(&[]).await.is_empty());
        let batch: Vec<Change> = (1..=3).map(|i| change("src", i, i as i64)).collect();
        for _ in 0..2 {
            let outcome = sink.deliver(&batch).await;
            assert_eq!(outcome.len(), 3);
            for o in &outcome {
                let e = o.as_ref().unwrap_err();
                assert_eq!(e.class, ErrorClass::Retryable);
                assert!(!e.message.contains("secret-pw"), "{}", e.message);
            }
        }
    }

    fn sink(extra: serde_json::Value) -> RedisSink {
        let mut config = serde_json::json!({"url": "redis://127.0.0.1:1", "stream": "s"});
        for (k, v) in extra.as_object().unwrap() {
            config[k] = v.clone();
        }
        RedisSink::new(RedisConfig::from_value(config).unwrap()).unwrap()
    }

    fn xadd_id() -> Value {
        Value::BulkString(b"1-0".to_vec())
    }

    /// A reply count that does not match the commands means the connection is out of step:
    /// every entry `Retryable`, the delivery stops and the connection is dropped.
    #[test]
    fn wrong_reply_count_halts_and_drops_the_connection() {
        for (extra, replies) in [
            (serde_json::json!({}), vec![xadd_id()]),
            (serde_json::json!({}), vec![xadd_id(), xadd_id(), xadd_id()]),
            (
                serde_json::json!({"wait_aof": {"local": true}}),
                vec![xadd_id(), xadd_id()],
            ),
        ] {
            let sink = sink(extra);
            let replies_of = Replies::new(&sink);
            let (results, reset) = replies_of.settle(&[4, 7], Ok(replies));
            assert!(reset);
            assert_eq!(results.iter().map(|(i, _)| *i).collect::<Vec<_>>(), [4, 7]);
            for (_, r) in &results {
                let e = r.as_ref().unwrap_err();
                assert_eq!(e.class, ErrorClass::Retryable);
                assert!(e.message.contains("out of step"), "{}", e.message);
            }
            assert!(replies_of.halted().is_some());
        }
    }

    #[test]
    fn replies_map_per_entry() {
        let sink = sink(serde_json::json!({}));
        let replies = Replies::new(&sink);
        let wrongtype = redis::parse_redis_value(b"-WRONGTYPE not a stream\r\n").unwrap();
        let (results, reset) = replies.settle(&[0, 1], Ok(vec![xadd_id(), wrongtype]));
        assert!(!reset && replies.halted().is_none());
        assert!(results[0].1.is_ok());
        assert_eq!(results[1].1.as_ref().unwrap_err().class, ErrorClass::Fatal);
        // An I/O error stops the delivery and drops the connection.
        let io = RedisError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        let (results, reset) = replies.settle(&[2], Err(io));
        assert!(reset && replies.halted().is_some());
        assert_eq!(
            results[0].1.as_ref().unwrap_err().class,
            ErrorClass::Retryable
        );
    }

    /// Secrets are scrubbed from any text, also outside a URL (a redis-rs error may print the
    /// connection info its own way).
    #[test]
    fn scrub_removes_secrets() {
        let sink = RedisSink::new(
            RedisConfig::from_value(serde_json::json!({
                "url": "redis://127.0.0.1:1",
                "stream": "s",
                "auth": {"password": "p@ss w0rd"},
            }))
            .unwrap(),
        )
        .unwrap();
        let m = sink.scrub("auth with p@ss w0rd at redis://u:p@ss w0rd@h failed");
        assert!(!m.contains("w0rd"), "{m}");
        let sink = RedisSink::new(
            RedisConfig::from_value(serde_json::json!({
                "url": "redis://u:pa%40ss@127.0.0.1:1",
                "stream": "s",
            }))
            .unwrap(),
        )
        .unwrap();
        let m = sink.scrub("password: Some(\"pa@ss\"), raw pa%40ss");
        assert!(!m.contains("pa@ss") && !m.contains("pa%40ss"), "{m}");
    }
}
