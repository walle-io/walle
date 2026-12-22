//! The exactly_once sink: one JetStream atomic batch per `write`, holding the batch's changes in
//! order and then the partition's offset marker.
//!
//! - **The marker.** Partition `p` of pipeline `x` keeps its position on the subject
//!   `{offsets_prefix}.x.p`, as JSON: `{"v":1,"kind":"commit","next":K,"seq":S,"epoch":E}`. The
//!   last message on that subject is the partition's commit. A session's `open` writes a `fence`
//!   marker that copies the last commit (or holds none), so the position reads the same after it.
//!   A commit that carries a walle log identity is written as `"v":2` with `"log":"<uuid>"` added
//!   (the fence copies it too); a commit without one stays `"v":1`. A reader accepts both, and
//!   rejects a v1 marker with a `log` or a v2 marker without a valid one.
//! - **Fencing.** Every marker carries `Nats-Expected-Last-Subject-Sequence: L`, where *L* is the
//!   stream sequence of the last marker this session wrote or saw. A newer `open` moves the
//!   subject's last sequence past *L*, so the older session's next commit fails with 10071
//!   (`Fenced`) and nothing of its batch is stored.
//! - **Atomicity.** The changes and the marker are one atomic batch: the server stores all of it
//!   or nothing. A change carries no `Nats-Msg-Id` (a duplicate id would reject the batch); the
//!   marker alone makes a retried write safe, because the worker resolves `Unknown` by reopening
//!   and comparing *S*.
//! - **Strict open.** The stream that binds the marker subject must also bind the template's
//!   subject pattern and `{offsets_prefix}.{pipeline}.*`, allow atomic publish, and persist
//!   synchronously, on a server of at least 2.12.1. Otherwise `open` is `Fatal`, naming what is
//!   missing. walle never creates or alters the stream.
//!
//! The sink and all its sessions share one lazy connection (one per pipeline).

use std::sync::Arc;
use std::time::Duration;

use async_nats::HeaderMap;
use async_nats::header::NATS_EXPECTED_LAST_SUBJECT_SEQUENCE;
use async_nats::jetstream::context::GetStreamByNameErrorKind;
use async_nats::jetstream::stream::{self, LastRawMessageErrorKind, PersistenceMode};
use async_trait::async_trait;
use bytes::Bytes;
use opentelemetry::metrics::Meter;
use serde::{Deserialize, Serialize};
use walle_core::Change;
use walle_core::log::{LogId, Offset};
use walle_core::sink::{
    Delivery, SinkCommit, SinkError, SinkSession, TransactionalSink, TxnOutcome,
};
use walle_telemetry::NatsMetrics;
use walle_telemetry::trace::current_traceparent;

use crate::atomic::{AtomicError, AtomicMsg, BATCH_HEADER_OVERHEAD, MAX_BATCH, publish_atomic};
use crate::config::NatsConfig;
use crate::conn::{Conn, Connected};
use crate::message::{EncodeOptions, encode, encoded_len, under_prefix};
use crate::sink::check_connect_config;
use crate::subject::{SubjectTemplate, subject_matches, valid_token};

/// The most changes one `write` may carry: an atomic batch holds [`MAX_BATCH`] messages, and the
/// marker takes one.
pub const MAX_TXN_CHANGES: usize = MAX_BATCH - 1;

/// `Retry` message of a write whose delivery fence was invalid before the batch was sent.
const FENCE_LOST: &str =
    "not sent: the delivery fence is no longer valid (the partition lease was lost)";

/// The oldest server whose atomic batches walle relies on.
const MIN_SERVER_VERSION: (u64, u64, u64) = (2, 12, 1);

/// The most header bytes a stored message may carry.
const MAX_HEADER_BYTES: usize = 64 * 1024;

/// Server rejections that no retry can fix: 10054 (over `max_msg_size`) and 10097 (headers too
/// large). The batch is rejected as a whole, since the code does not name the message (D9).
const FATAL_SERVER_CODES: [u64; 2] = [10054, 10097];

/// 10174: the stream does not allow atomic publish (it changed since the check at open).
const ATOMIC_DISABLED: u64 = 10174;

/// The marker subject of `partition` of `pipeline`.
pub(crate) fn marker_subject(prefix: &str, pipeline: &str, partition: u32) -> String {
    format!("{prefix}.{pipeline}.{partition}")
}

/// Whether any of a stream's `subjects` filters covers `pattern`. A `*` token of `pattern` is
/// compared as a literal token, so `t.>` and `t.*` cover `t.*`, and `t.a` does not.
fn covers(subjects: &[String], pattern: &str) -> bool {
    subjects
        .iter()
        .any(|filter| subject_matches(filter, pattern))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MarkerKind {
    /// Written by a `write`: the position it committed.
    Commit,
    /// Written by an `open`: a copy of the last commit, or none.
    Fence,
}

/// The payload of a marker message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OffsetMarker {
    pub kind: MarkerKind,
    pub commit: Option<SinkCommit>,
}

/// The marker's JSON form:
/// `{"v":1|2,"kind":"commit"|"fence","next":u64?,"seq":u64?,"epoch":u64?,"log":"<uuid>"?}`.
/// Version 2 is a version 1 marker plus the walle log identity (`log`); a marker whose commit has
/// no identity is still written as version 1.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkerJson {
    v: u32,
    kind: MarkerKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    next: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log: Option<String>,
}

impl OffsetMarker {
    /// The marker an `open` writes: a copy of the last commit (its `log` too), or none.
    pub(crate) fn fence(committed: Option<SinkCommit>) -> OffsetMarker {
        OffsetMarker {
            kind: MarkerKind::Fence,
            commit: committed,
        }
    }

    pub(crate) fn to_json(self) -> Vec<u8> {
        let log = self.commit.and_then(|c| c.log);
        let json = MarkerJson {
            v: if log.is_some() { 2 } else { 1 },
            kind: self.kind,
            next: self.commit.map(|c| c.next.0),
            seq: self.commit.map(|c| c.seq),
            epoch: self.commit.map(|c| c.epoch),
            log: log.map(|l| l.to_string()),
        };
        serde_json::to_vec(&json).expect("a marker serializes")
    }

    /// Parse a marker. `Err` holds the reason.
    pub(crate) fn parse(payload: &[u8]) -> Result<OffsetMarker, String> {
        let json: MarkerJson = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
        let log = match (json.v, &json.log) {
            (1, None) => None,
            (1, Some(_)) => return Err("a version 1 marker must not carry a log".into()),
            (2, None) => return Err("a version 2 marker needs a log".into()),
            (2, Some(log)) => Some(
                log.parse::<LogId>()
                    .map_err(|e| format!("bad marker log {log:?}: {e}"))?,
            ),
            (v, _) => return Err(format!("unknown marker version {v}")),
        };
        let commit = match (json.next, json.seq, json.epoch) {
            (Some(next), Some(seq), Some(epoch)) => Some(SinkCommit {
                next: Offset(next),
                seq,
                epoch,
                log,
            }),
            (None, None, None) => None,
            _ => return Err("next, seq and epoch must be set together".into()),
        };
        if log.is_some() && commit.is_none() {
            return Err("a log without a position".into());
        }
        if json.kind == MarkerKind::Commit && commit.is_none() {
            return Err("a commit marker without a position".into());
        }
        Ok(OffsetMarker {
            kind: json.kind,
            commit,
        })
    }
}

/// `(major, minor, patch)` of a server `version` such as `2.12.1`, `2.12.1-RC.1` or
/// `2.12.1+build`, and whether it is a pre-release (a `-` suffix).
fn parse_version(version: &str) -> Option<((u64, u64, u64), bool)> {
    let without_build = version.split('+').next()?;
    let (core, pre_release) = match without_build.split_once('-') {
        Some((core, _)) => (core, true),
        None => (without_build, false),
    };
    let mut parts = core.split('.').map(|p| p.parse::<u64>().ok());
    let major = parts.next()??;
    let minor = parts.next()??;
    let patch = parts.next().unwrap_or(Some(0))?;
    Some(((major, minor, patch), pre_release))
}

pub(crate) fn check_server_version(version: &str) -> Result<(), SinkError> {
    let (a, b, c) = MIN_SERVER_VERSION;
    match parse_version(version) {
        // A pre-release of the minimum itself comes before it.
        Some((v, pre_release))
            if v > MIN_SERVER_VERSION || (v == MIN_SERVER_VERSION && !pre_release) =>
        {
            Ok(())
        }
        Some(_) => Err(SinkError::fatal(format!(
            "exactly_once needs nats-server {a}.{b}.{c} or newer (atomic batches); the server is \
             {version}"
        ))),
        None => Err(SinkError::fatal(format!(
            "exactly_once needs nats-server {a}.{b}.{c} or newer; cannot read the server version \
             {version:?}"
        ))),
    }
}

/// The `open` error for a failed fence of `subject`: `Fatal` for a server rejection no retry can
/// fix, else `Retryable` (a concurrent open, an outage, an unknown outcome: a stored fence is
/// harmless, the next open fences again).
fn fence_error(pipeline: &str, partition: u32, subject: &str, e: AtomicError) -> SinkError {
    match e {
        AtomicError::WrongLastSequence(_) => SinkError::retryable(format!(
            "another session opened partition {partition} of pipeline {pipeline} concurrently \
             ({subject})"
        )),
        e @ AtomicError::Server { err_code, .. }
            if FATAL_SERVER_CODES.contains(&err_code) || err_code == ATOMIC_DISABLED =>
        {
            SinkError::fatal(format!("fencing {subject}: {e}"))
        }
        other => SinkError::retryable(format!("fencing {subject}: {other}")),
    }
}

/// A marker message on `subject` that expects `last` as the subject's last sequence.
fn marker_msg(subject: &str, last: u64, marker: OffsetMarker) -> AtomicMsg {
    let mut headers = HeaderMap::new();
    headers.insert(
        NATS_EXPECTED_LAST_SUBJECT_SEQUENCE,
        last.to_string().as_str(),
    );
    AtomicMsg {
        subject: subject.to_owned(),
        headers,
        payload: Bytes::from(marker.to_json()),
    }
}

/// The exactly_once NATS sink of one pipeline (see the module docs).
pub struct NatsTransactionalSink {
    pipeline: String,
    conn: Arc<Conn>,
    template: Arc<SubjectTemplate>,
    /// The configured `stream`: the stream that binds the marker subject must be this one.
    stream: Option<String>,
    offsets_prefix: String,
    /// `transactions.timeout_ms`: the bound of one atomic batch.
    timeout: Duration,
}

impl NatsTransactionalSink {
    /// Validate `config` for `pipeline` and parse the subject template; metrics go to the global
    /// meter. A missing `transactions` block means its defaults. Invalid config is `Fatal`. No
    /// server is contacted.
    pub fn new(pipeline: &str, config: NatsConfig) -> Result<NatsTransactionalSink, SinkError> {
        Self::with_metrics(pipeline, config, NatsMetrics::new(&global_meter()))
    }

    /// [`new`](Self::new), recording into `metrics`.
    pub fn with_metrics(
        pipeline: &str,
        config: NatsConfig,
        metrics: NatsMetrics,
    ) -> Result<NatsTransactionalSink, SinkError> {
        check_connect_config(&config)?;
        if !valid_token(pipeline) {
            return Err(SinkError::fatal(format!(
                "exactly_once: pipeline id {pipeline:?} cannot be a NATS subject token (it is \
                 empty or contains '.', '*', '>', whitespace or a control character); it names \
                 the offset marker subjects"
            )));
        }
        let template = SubjectTemplate::parse(&config.subject)?;
        let transactions = config.transactions();
        let pattern = template.pattern();
        if under_prefix(&pattern, &transactions.offsets_prefix) {
            return Err(SinkError::fatal(format!(
                "exactly_once: subject {:?} is under transactions.offsets_prefix {:?}, which \
                 walle keeps for its offset markers",
                config.subject, transactions.offsets_prefix
            )));
        }
        Ok(NatsTransactionalSink {
            pipeline: pipeline.to_owned(),
            stream: config.stream.clone(),
            offsets_prefix: transactions.offsets_prefix,
            timeout: Duration::from_millis(transactions.timeout_ms),
            conn: Arc::new(Conn::new(config, metrics, pattern)),
            template: Arc::new(template),
        })
    }

    /// [`open`](TransactionalSink::open), returning the concrete session.
    pub async fn open_session(
        &self,
        partition: u32,
    ) -> Result<(NatsSession, Option<SinkCommit>), SinkError> {
        let connected = self.conn.get().await?;
        check_server_version(&connected.client.server_info().version)?;
        let subject = marker_subject(&self.offsets_prefix, &self.pipeline, partition);
        let stream = self.offsets_stream(connected, &subject).await?;
        let last = self.last_marker(connected, &stream.name, &subject).await?;
        let (last_seq, committed) = match last {
            None => (0, None),
            Some((seq, marker)) => (seq, marker.commit),
        };

        // Fence: move the marker subject past every earlier session's `L`.
        let msg = marker_msg(&subject, last_seq, OffsetMarker::fence(committed));
        let ack = publish_atomic(&connected.client, vec![msg], self.timeout)
            .await
            .map_err(|e| fence_error(&self.pipeline, partition, &subject, e))?;
        tracing::debug!(
            pipeline = %self.pipeline,
            partition,
            stream = %stream.name,
            marker = ack.last_seq,
            ?committed,
            "nats transactional session open"
        );
        let session = NatsSession {
            conn: Arc::clone(&self.conn),
            template: Arc::clone(&self.template),
            partition,
            subject,
            offsets_prefix: self.offsets_prefix.clone(),
            stream,
            timeout: self.timeout,
            last_seq: ack.last_seq,
        };
        Ok((session, committed))
    }

    /// The stream that binds `subject`, checked against the exactly_once requirements.
    async fn offsets_stream(
        &self,
        connected: &Connected,
        subject: &str,
    ) -> Result<StreamFacts, SinkError> {
        let name = connected
            .js
            .stream_by_subject(subject)
            .await
            .map_err(|e| match e.kind() {
                GetStreamByNameErrorKind::NotFound => SinkError::fatal(format!(
                    "no stream binds {subject}; exactly_once needs one stream that binds it and \
                     every data subject"
                )),
                _ => SinkError::retryable(format!("nats stream lookup of {subject}: {e}")),
            })?;
        if let Some(expected) = &self.stream
            && *expected != name
        {
            return Err(SinkError::fatal(format!(
                "{subject} is bound by stream {name}, not by the configured stream {expected}"
            )));
        }
        let stream = connected
            .js
            .get_stream(&name)
            .await
            .map_err(|e| SinkError::retryable(format!("nats stream info of {name}: {e}")))?;
        let config = &stream.cached_info().config;
        let patterns = [
            self.template.pattern(),
            format!("{}.{}.*", self.offsets_prefix, self.pipeline),
        ];
        check_stream(&name, config, &patterns)?;
        Ok(StreamFacts {
            name,
            subjects: config.subjects.clone(),
            // `-1` (and `0`) mean no limit.
            max_msg_size: usize::try_from(config.max_message_size)
                .ok()
                .filter(|&m| m > 0),
        })
    }

    /// The last marker on `subject` and its stream sequence, or `None` when there is none.
    async fn last_marker(
        &self,
        connected: &Connected,
        stream: &str,
        subject: &str,
    ) -> Result<Option<(u64, OffsetMarker)>, SinkError> {
        let handle = connected
            .js
            .get_stream_no_info(stream)
            .await
            .map_err(|e| SinkError::retryable(format!("nats stream {stream}: {e}")))?;
        match handle.get_last_raw_message_by_subject(subject).await {
            Ok(m) => {
                let marker = OffsetMarker::parse(&m.payload).map_err(|reason| {
                    SinkError::fatal(format!(
                        "foreign message on {subject} (stream {stream}, sequence {}): {reason}",
                        m.sequence
                    ))
                })?;
                Ok(Some((m.sequence, marker)))
            }
            Err(e) if e.kind() == LastRawMessageErrorKind::NoMessageFound => Ok(None),
            Err(e) => Err(SinkError::retryable(format!(
                "nats last message on {subject}: {e}"
            ))),
        }
    }
}

/// The exactly_once requirements on stream `name`: atomic batches allowed, synchronous
/// persistence, and every one of `patterns` bound.
fn check_stream(name: &str, config: &stream::Config, patterns: &[String]) -> Result<(), SinkError> {
    match stream_problems(name, config, patterns).into_iter().next() {
        Some(problem) => Err(SinkError::fatal(problem)),
        None => Ok(()),
    }
}

/// Every exactly_once requirement that stream `name` (with `config`) does not meet, one message
/// each. Shared by `open` (which stops at the first) and `walle check --connect`.
pub(crate) fn stream_problems(
    name: &str,
    config: &stream::Config,
    patterns: &[String],
) -> Vec<String> {
    let mut problems = Vec::new();
    if !config.allow_atomic_publish {
        problems.push(format!(
            "stream {name} does not set allow_atomic; exactly_once needs atomic batches"
        ));
    }
    // nats-server 2.15 refuses this with allow_atomic; checked in case a server does not.
    if config.persist_mode == Some(PersistenceMode::Async) {
        problems.push(format!(
            "stream {name} has persist_mode: async; exactly_once needs the default \
             (synchronous) persist mode"
        ));
    }
    for pattern in patterns {
        if !covers(&config.subjects, pattern) {
            problems.push(format!(
                "stream {name} does not bind {pattern} (its subjects: {:?}); exactly_once \
                 needs one stream that binds every data subject and the offset markers",
                config.subjects
            ));
        }
    }
    problems
}

/// What a session needs of the offsets stream, read at `open`.
#[derive(Debug, Clone)]
struct StreamFacts {
    name: String,
    subjects: Vec<String>,
    /// `max_msg_size`, or `None` for no limit.
    max_msg_size: Option<usize>,
}

fn global_meter() -> Meter {
    opentelemetry::global::meter("walle")
}

#[async_trait]
impl TransactionalSink for NatsTransactionalSink {
    fn kind(&self) -> &'static str {
        "nats"
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        let (session, committed) = self.open_session(partition).await?;
        Ok((Box::new(session), committed))
    }
}

/// An open, fencing session of one partition.
pub struct NatsSession {
    conn: Arc<Conn>,
    template: Arc<SubjectTemplate>,
    partition: u32,
    /// The marker subject.
    subject: String,
    offsets_prefix: String,
    stream: StreamFacts,
    timeout: Duration,
    /// *L*: the stream sequence of the last marker this session wrote or saw.
    last_seq: u64,
}

impl NatsSession {
    /// The batch's messages, or the indexes of the changes that can never be stored. `limit` is
    /// the most bytes a stored message may take; each change must fit it, and the header limit,
    /// with room for the batch headers [`publish_atomic`] adds.
    fn encode_all(
        &self,
        batch: &[Change],
        limit: usize,
        delivery: Option<Delivery<'_>>,
    ) -> Result<Vec<AtomicMsg>, Vec<(usize, SinkError)>> {
        let traceparent = current_traceparent();
        let opts = EncodeOptions {
            msg_id: false,
            expected_stream: None,
            reserved_prefix: Some(&self.offsets_prefix),
            max_payload: limit.saturating_sub(BATCH_HEADER_OVERHEAD),
            fencing: None,
        };
        let mut msgs = Vec::with_capacity(batch.len() + 1);
        let mut rejected = Vec::new();
        for (i, c) in batch.iter().enumerate() {
            let opts = EncodeOptions {
                fencing: delivery.map(|d| d.fencing(i, c)),
                ..opts
            };
            match self.encode_one(c, traceparent.as_deref(), opts) {
                Ok(m) => msgs.push(m),
                Err(e) => rejected.push((i, e)),
            }
        }
        if rejected.is_empty() {
            Ok(msgs)
        } else {
            Err(rejected)
        }
    }

    fn encode_one(
        &self,
        c: &Change,
        traceparent: Option<&str>,
        opts: EncodeOptions<'_>,
    ) -> Result<AtomicMsg, SinkError> {
        let e = encode(&self.template, c, traceparent, opts)?;
        if !covers(&self.stream.subjects, &e.subject) {
            return Err(SinkError::fatal(format!(
                "subject {:?} is not bound by stream {} (its subjects: {:?}); an exactly_once \
                 batch goes to one stream",
                e.subject, self.stream.name, self.stream.subjects
            )));
        }
        let header_bytes = encoded_len(&e) - e.payload.len();
        if header_bytes > MAX_HEADER_BYTES - BATCH_HEADER_OVERHEAD {
            return Err(SinkError::fatal(format!(
                "message for subject {:?} has {header_bytes} bytes of headers; with the \
                 {BATCH_HEADER_OVERHEAD} bytes of atomic batch headers that is over the limit of \
                 {MAX_HEADER_BYTES}",
                e.subject
            )));
        }
        Ok(AtomicMsg {
            subject: e.subject,
            headers: e.headers,
            payload: e.payload,
        })
    }
}

#[async_trait]
impl SinkSession for NatsSession {
    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome {
        self.write_with(batch, commit, None).await
    }

    /// Like `write`, but the messages carry `walle-pipeline`, `walle-partition`, `walle-epoch`
    /// (a replayed change: the replay headers instead) and their `offset` (the same shape as at_least_once). The fence is checked once, right before the atomic
    /// batch is sent: the batch is invisible until its commit message, so a lost fence before it
    /// returns `Retry` and nothing is stored. A batch already handed to async-nats when the
    /// fence turns invalid can still commit; the offset markers (`WrongLastSequence`) reject a
    /// session a newer owner has fenced.
    async fn write_fenced(
        &mut self,
        batch: &[Change],
        delivery: Delivery<'_>,
        commit: SinkCommit,
    ) -> TxnOutcome {
        self.write_with(batch, commit, Some(delivery)).await
    }
}

impl NatsSession {
    async fn write_with(
        &mut self,
        batch: &[Change],
        commit: SinkCommit,
        delivery: Option<Delivery<'_>>,
    ) -> TxnOutcome {
        let connected = match self.conn.get().await {
            Ok(c) => c,
            Err(e) => return TxnOutcome::Retry(e),
        };
        let server_max = connected.client.server_info().max_payload;
        let limit = self
            .stream
            .max_msg_size
            .map_or(server_max, |m| m.min(server_max));
        // Unreachable today (`max_batch_fits_atomic_limit` keeps worker batches within the
        // limit); checked before encoding so an oversized batch never costs an encode.
        if batch.len() > MAX_TXN_CHANGES {
            return TxnOutcome::Retry(SinkError::fatal(format!(
                "an exactly_once nats write holds at most {MAX_TXN_CHANGES} changes, not {}",
                batch.len()
            )));
        }
        let mut msgs = match self.encode_all(batch, limit, delivery) {
            Ok(msgs) => msgs,
            Err(rejected) => return TxnOutcome::Rejected(rejected),
        };
        let marker = OffsetMarker {
            kind: MarkerKind::Commit,
            commit: Some(commit),
        };
        msgs.push(marker_msg(&self.subject, self.last_seq, marker));

        if delivery.is_some_and(|d| !d.fence.is_valid()) {
            return TxnOutcome::Retry(SinkError::retryable(FENCE_LOST));
        }
        match publish_atomic(&connected.client, msgs, self.timeout).await {
            Ok(ack) => {
                self.last_seq = ack.last_seq;
                TxnOutcome::Committed
            }
            Err(AtomicError::WrongLastSequence(d)) => TxnOutcome::Fenced(format!(
                "a newer session owns partition {} ({}): {d}",
                self.partition, self.subject
            )),
            Err(e @ AtomicError::Unknown(_)) => {
                TxnOutcome::Unknown(SinkError::retryable(e.to_string()))
            }
            Err(e @ AtomicError::Server { err_code, .. })
                if FATAL_SERVER_CODES.contains(&err_code) && !batch.is_empty() =>
            {
                let message = e.to_string();
                TxnOutcome::Rejected(
                    (0..batch.len())
                        .map(|i| (i, SinkError::fatal(message.clone())))
                        .collect(),
                )
            }
            Err(e @ (AtomicError::Server { .. } | AtomicError::Transport(_))) => {
                TxnOutcome::Retry(SinkError::retryable(e.to_string()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use walle_core::sink::ErrorClass;

    fn config(extra: serde_json::Value) -> NatsConfig {
        let mut config =
            serde_json::json!({"servers": "nats://127.0.0.1:1", "subject": "t.{table}"});
        for (k, v) in extra.as_object().cloned().unwrap_or_default() {
            config[k] = v;
        }
        NatsConfig::from_value(config).unwrap()
    }

    fn fatal_msg(r: Result<NatsTransactionalSink, SinkError>) -> String {
        let e = r.err().expect("an error");
        assert_eq!(e.class, ErrorClass::Fatal);
        e.message
    }

    #[test]
    fn marker_round_trips() {
        let commit = SinkCommit {
            next: Offset(42),
            seq: 7,
            epoch: 1_700_000_000_123,
            log: None,
        };
        for marker in [
            OffsetMarker {
                kind: MarkerKind::Commit,
                commit: Some(commit),
            },
            OffsetMarker {
                kind: MarkerKind::Fence,
                commit: Some(commit),
            },
            OffsetMarker {
                kind: MarkerKind::Fence,
                commit: None,
            },
        ] {
            assert_eq!(OffsetMarker::parse(&marker.to_json()), Ok(marker));
        }
        assert_eq!(
            String::from_utf8(
                OffsetMarker {
                    kind: MarkerKind::Commit,
                    commit: Some(commit)
                }
                .to_json()
            )
            .unwrap(),
            r#"{"v":1,"kind":"commit","next":42,"seq":7,"epoch":1700000000123}"#
        );
        assert_eq!(
            OffsetMarker {
                kind: MarkerKind::Fence,
                commit: None
            }
            .to_json(),
            br#"{"v":1,"kind":"fence"}"#
        );
        for foreign in [
            &b"marker"[..],
            br#"{}"#,
            br#"{"v":2,"kind":"fence"}"#,
            br#"{"v":1,"kind":"commit"}"#,
            br#"{"v":1,"kind":"fence","next":1}"#,
            br#"{"v":1,"kind":"other"}"#,
            br#"{"v":1,"kind":"fence","extra":1}"#,
        ] {
            assert!(
                OffsetMarker::parse(foreign).is_err(),
                "{}",
                String::from_utf8_lossy(foreign)
            );
        }
    }

    const LOG_A: &str = "0190a0b0-c0d0-7e0f-8a1b-2c3d4e5f6a7b";

    fn commit_with(log: Option<LogId>) -> SinkCommit {
        SinkCommit {
            next: Offset(42),
            seq: 7,
            epoch: 1_700_000_000_123,
            log,
        }
    }

    fn log_a() -> LogId {
        LOG_A.parse().unwrap()
    }

    #[test]
    fn marker_v2_round_trips_identity() {
        let marker = OffsetMarker {
            kind: MarkerKind::Commit,
            commit: Some(commit_with(Some(log_a()))),
        };
        assert_eq!(
            String::from_utf8(marker.to_json()).unwrap(),
            format!(
                r#"{{"v":2,"kind":"commit","next":42,"seq":7,"epoch":1700000000123,"log":"{LOG_A}"}}"#
            )
        );
        assert_eq!(OffsetMarker::parse(&marker.to_json()), Ok(marker));
    }

    #[test]
    fn marker_v1_reads_without_identity() {
        let parsed = OffsetMarker::parse(
            br#"{"v":1,"kind":"commit","next":42,"seq":7,"epoch":1700000000123}"#,
        )
        .unwrap();
        assert_eq!(parsed.commit, Some(commit_with(None)));
    }

    #[test]
    fn marker_v2_without_log_is_rejected() {
        let err = OffsetMarker::parse(
            br#"{"v":2,"kind":"commit","next":42,"seq":7,"epoch":1700000000123}"#,
        )
        .unwrap_err();
        assert!(err.contains("log"), "{err}");
    }

    #[test]
    fn marker_v2_with_bad_log_is_rejected() {
        for bad in [
            "not-a-uuid",
            "0190A0B0C0D07E0F8A1B2C3D4E5F6A7B",
            "{0190a0b0-c0d0-7e0f-8a1b-2c3d4e5f6a7b}",
        ] {
            let payload =
                format!(r#"{{"v":2,"kind":"commit","next":42,"seq":7,"epoch":1,"log":"{bad}"}}"#);
            assert!(OffsetMarker::parse(payload.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn marker_v1_with_log_is_rejected() {
        let payload =
            format!(r#"{{"v":1,"kind":"commit","next":42,"seq":7,"epoch":1,"log":"{LOG_A}"}}"#);
        assert!(OffsetMarker::parse(payload.as_bytes()).is_err());
    }

    #[test]
    fn marker_v2_log_without_position_is_rejected() {
        let payload = format!(r#"{{"v":2,"kind":"fence","log":"{LOG_A}"}}"#);
        assert!(OffsetMarker::parse(payload.as_bytes()).is_err());
    }

    #[test]
    fn fence_copies_identity() {
        let commit = commit_with(Some(log_a()));
        let fence = OffsetMarker::fence(Some(commit));
        assert_eq!(fence.kind, MarkerKind::Fence);
        let json = String::from_utf8(fence.to_json()).unwrap();
        assert!(json.contains(&format!(r#""log":"{LOG_A}""#)), "{json}");
        assert_eq!(
            OffsetMarker::parse(json.as_bytes()).unwrap().commit,
            Some(commit)
        );
        assert_eq!(OffsetMarker::fence(None).commit, None);
    }

    #[test]
    fn marker_subject_rules() {
        assert_eq!(
            marker_subject("walle.offsets", "p1", 3),
            "walle.offsets.p1.3"
        );
        assert_eq!(marker_subject("x", "orders-cdc", 0), "x.orders-cdc.0");
        // A template under the offsets prefix is refused at build.
        for subject in ["walle.offsets.{table}", "walle.offsets"] {
            let msg = fatal_msg(NatsTransactionalSink::new(
                "p",
                config(serde_json::json!({ "subject": subject })),
            ));
            assert!(msg.contains("walle.offsets"), "{msg}");
        }
        let msg = fatal_msg(NatsTransactionalSink::new(
            "p",
            config(serde_json::json!({
                "subject": "o.{table}", "transactions": {"offsets_prefix": "o"}})),
        ));
        assert!(msg.contains("offsets_prefix"), "{msg}");
        // Not a token boundary: allowed.
        NatsTransactionalSink::new(
            "p",
            config(serde_json::json!({ "subject": "walle.offsetsx.{table}" })),
        )
        .unwrap();
    }

    #[test]
    fn pipeline_id_with_dot_is_fatal() {
        for bad in ["a.b", "a b", "a*", "a>", ""] {
            let msg = fatal_msg(NatsTransactionalSink::new(
                bad,
                config(serde_json::json!({})),
            ));
            assert!(msg.contains("pipeline id"), "{msg}");
        }
        NatsTransactionalSink::new("orders-cdc_1", config(serde_json::json!({}))).unwrap();
    }

    #[test]
    fn new_needs_no_server_and_validates() {
        let sink = NatsTransactionalSink::new("p", config(serde_json::json!({}))).unwrap();
        assert_eq!(sink.kind(), "nats");
        assert_eq!(sink.offsets_prefix, "walle.offsets");
        assert_eq!(sink.timeout, Duration::from_secs(5));
        let msg = fatal_msg(NatsTransactionalSink::new(
            "p",
            config(serde_json::json!({ "subject": "t.{nope}" })),
        ));
        assert!(msg.contains("nope"), "{msg}");
    }

    #[test]
    fn max_batch_fits_atomic_limit() {
        assert_eq!(MAX_TXN_CHANGES + 1, MAX_BATCH);
        const { assert!(walle_worker::WorkerConfig::DEFAULT_MAX_BATCH <= MAX_TXN_CHANGES) };
    }

    #[test]
    fn coverage_compares_wildcards_literally() {
        let subjects = |s: &[&str]| s.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        assert!(covers(&subjects(&["t.>"]), "t.*"));
        assert!(covers(&subjects(&["t.*"]), "t.*"));
        assert!(covers(&subjects(&["x", "t.*"]), "t.*"));
        assert!(covers(&subjects(&[">"]), "t.*.*"));
        assert!(!covers(&subjects(&["t.a"]), "t.*"));
        assert!(!covers(&subjects(&["t.*"]), "t.*.*"));
        assert!(!covers(&subjects(&["t.*.x"]), "t.*.*"));
        assert!(!covers(&subjects(&[]), "t"));
        assert!(covers(&subjects(&["walle.offsets.>"]), "walle.offsets.p.*"));
        assert!(!covers(
            &subjects(&["walle.offsets.q.*"]),
            "walle.offsets.p.*"
        ));
    }

    #[test]
    fn stream_requirements() {
        let good = stream::Config {
            name: "EOS".into(),
            subjects: vec!["t.>".into(), "walle.offsets.>".into()],
            allow_atomic_publish: true,
            ..Default::default()
        };
        let patterns = ["t.*".to_owned(), "walle.offsets.p.*".to_owned()];
        check_stream("EOS", &good, &patterns).unwrap();
        let fails = |config: stream::Config| {
            let e = check_stream("EOS", &config, &patterns).unwrap_err();
            assert_eq!(e.class, ErrorClass::Fatal);
            assert!(e.message.contains("EOS"), "{}", e.message);
            e.message
        };
        let msg = fails(stream::Config {
            allow_atomic_publish: false,
            ..good.clone()
        });
        assert!(msg.contains("allow_atomic"), "{msg}");
        let msg = fails(stream::Config {
            persist_mode: Some(PersistenceMode::Async),
            ..good.clone()
        });
        assert!(msg.contains("persist_mode: async"), "{msg}");
        check_stream(
            "EOS",
            &stream::Config {
                persist_mode: Some(PersistenceMode::Default),
                ..good.clone()
            },
            &patterns,
        )
        .unwrap();
        let msg = fails(stream::Config {
            subjects: vec!["t.a".into(), "walle.offsets.>".into()],
            ..good.clone()
        });
        assert!(msg.contains("does not bind t.*"), "{msg}");
        let msg = fails(stream::Config {
            subjects: vec!["t.>".into(), "walle.offsets.p.0".into()],
            ..good
        });
        assert!(msg.contains("does not bind walle.offsets.p.*"), "{msg}");
    }

    #[test]
    fn fence_errors() {
        let class = |e| fence_error("p", 0, "walle.offsets.p.0", e).class;
        let server = |err_code| AtomicError::Server {
            code: 400,
            err_code,
            description: String::new(),
        };
        for code in [10054, 10097, 10174] {
            assert_eq!(class(server(code)), ErrorClass::Fatal, "{code}");
        }
        assert_eq!(class(server(10077)), ErrorClass::Retryable);
        let e = fence_error(
            "p",
            3,
            "walle.offsets.p.3",
            AtomicError::WrongLastSequence("x".into()),
        );
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.contains("partition 3"), "{}", e.message);
        assert_eq!(
            class(AtomicError::Unknown(String::new())),
            ErrorClass::Retryable
        );
        assert_eq!(
            class(AtomicError::Transport(String::new())),
            ErrorClass::Retryable
        );
    }

    #[test]
    fn server_versions() {
        for ok in [
            "2.12.1",
            "2.12.1+build",
            "2.12.2",
            "2.12.2-RC.1",
            "2.15.3",
            "3.0.0",
            "2.13",
        ] {
            check_server_version(ok).unwrap_or_else(|e| panic!("{ok}: {e:?}"));
        }
        for old in ["2.12.0", "2.11.9", "1.99.99", "2.12.1-RC.1", "2.12.1-beta"] {
            let e = check_server_version(old).unwrap_err();
            assert_eq!(e.class, ErrorClass::Fatal);
            assert!(
                e.message.contains("2.12.1") && e.message.contains(old),
                "{}",
                e.message
            );
        }
        let e = check_server_version("v?").unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
    }

    /// A session over a stream binding `t.>` and the markers, built without a server.
    fn offline_session() -> NatsSession {
        let config = config(serde_json::json!({}));
        let template = SubjectTemplate::parse(&config.subject).unwrap();
        NatsSession {
            conn: Arc::new(Conn::new(
                config,
                NatsMetrics::new(&global_meter()),
                template.pattern(),
            )),
            template: Arc::new(template),
            partition: 0,
            subject: marker_subject("walle.offsets", "p", 0),
            offsets_prefix: "walle.offsets".into(),
            stream: StreamFacts {
                name: "EOS".into(),
                subjects: vec!["t.>".into(), "walle.offsets.>".into()],
                max_msg_size: None,
            },
            timeout: Duration::from_secs(1),
            last_seq: 0,
        }
    }

    fn with_text(lsn: u64, bytes: usize) -> Change {
        let mut c = walle_testkit::change("src", lsn, lsn as i64);
        c.after = Some(walle_core::Row(vec![
            walle_core::Value::Int(lsn as i64),
            walle_core::Value::Text("x".repeat(bytes)),
        ]));
        c
    }

    fn with_header(lsn: u64, value_len: usize) -> Change {
        let mut c = walle_testkit::change("src", lsn, lsn as i64);
        let headers = walle_core::RouteValue::Map(
            [("x-big".to_owned(), "v".repeat(value_len))]
                .into_iter()
                .collect(),
        );
        c.route = Some(Arc::new(walle_core::Route(
            [("headers".to_owned(), headers)].into_iter().collect(),
        )));
        c
    }

    fn rejected(r: Result<Vec<AtomicMsg>, Vec<(usize, SinkError)>>) -> Vec<usize> {
        r.expect_err("rejected")
            .iter()
            .map(|(i, e)| {
                assert_eq!(e.class, ErrorClass::Fatal);
                *i
            })
            .collect()
    }

    /// A change fits only with room for the batch headers: at `limit - BATCH_HEADER_OVERHEAD` it
    /// is accepted, one byte more is rejected alone. The same holds for the 64 KiB header limit.
    #[test]
    fn size_limits_leave_room_for_the_batch_headers() {
        let s = offline_session();
        let unlimited = EncodeOptions {
            msg_id: false,
            expected_stream: None,
            reserved_prefix: Some("walle.offsets"),
            max_payload: usize::MAX,
            fencing: None,
        };
        let sizes = |c: &Change| {
            let e = encode(&s.template, c, None, unlimited).unwrap();
            (encoded_len(&e), encoded_len(&e) - e.payload.len())
        };
        let small = walle_testkit::change("src", 1, 1);

        let (size, _) = sizes(&with_text(2, 100));
        let limit = size + BATCH_HEADER_OVERHEAD;
        let at = vec![small.clone(), with_text(2, 100), small.clone()];
        assert_eq!(
            s.encode_all(&at, limit, None).map(|m| m.len()).ok(),
            Some(3)
        );
        let over = vec![small.clone(), with_text(2, 101), small.clone()];
        assert_eq!(rejected(s.encode_all(&over, limit, None)), [1]);

        let (_, h1) = sizes(&with_header(2, 1));
        let fits = 1 + (MAX_HEADER_BYTES - BATCH_HEADER_OVERHEAD - h1);
        assert_eq!(
            sizes(&with_header(2, fits)).1 + BATCH_HEADER_OVERHEAD,
            MAX_HEADER_BYTES
        );
        let at = vec![small.clone(), with_header(2, fits), small.clone()];
        assert_eq!(
            s.encode_all(&at, 1 << 20, None).map(|m| m.len()).ok(),
            Some(3)
        );
        let over = vec![small.clone(), with_header(2, fits + 1), small];
        assert_eq!(rejected(s.encode_all(&over, 1 << 20, None)), [1]);
    }

    /// A replayed change in an atomic batch: the replay's idempotency key and headers, no
    /// `walle-epoch` (a receiver would take it for the live lease's), and no `Nats-Msg-Id`, so the
    /// stream's duplicate window, which has seen the live delivery, cannot drop it.
    #[test]
    fn a_replayed_change_is_marked_in_a_batch() {
        use walle_core::payload::hex;
        use walle_core::replay::{ReplayId, ReplayMark};
        let s = offline_session();
        let live = walle_testkit::change("src", 1, 1);
        let mut replayed = live.clone();
        replayed.replay = Some(Arc::new(ReplayMark {
            id: ReplayId("rp-7".into()),
            epoch: 5,
        }));
        let delivery = Delivery {
            pipeline: "p",
            partition: 3,
            epoch: 5,
            offsets: &[40, 41],
            fence: &walle_core::sink::AlwaysValid,
        };
        let batch = [live.clone(), replayed.clone()];
        let msgs = s.encode_all(&batch, 1 << 20, Some(delivery)).unwrap();
        let headers = |m: &AtomicMsg| {
            let mut headers: Vec<(String, String)> = (m.headers.iter())
                .filter(|(name, _)| {
                    let name = name.to_string();
                    name.starts_with("walle-") || name.eq_ignore_ascii_case("Nats-Msg-Id")
                })
                .map(|(name, values)| (name.to_string(), values[0].to_string()))
                .collect();
            headers.sort();
            headers
        };
        let live_key = hex(&live.idempotency_key());
        let key = hex(&replayed.idempotency_key());
        assert_ne!(key, live_key);
        let expected = |rows: &[(&str, &str)]| -> Vec<(String, String)> {
            let mut rows: Vec<_> = (rows.iter())
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect();
            rows.sort();
            rows
        };
        let common = headers(&msgs[0]);
        let common: Vec<(&str, &str)> = (common.iter())
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .filter(|(name, _)| !["walle-idempotency-key", "walle-epoch"].contains(name))
            .collect();
        assert!(common.contains(&("walle-pipeline", "p")), "{common:?}");
        assert!(common.contains(&("walle-partition", "3")), "{common:?}");
        let mut of_live = common.clone();
        of_live.extend([
            ("walle-idempotency-key", live_key.as_str()),
            ("walle-epoch", "5"),
        ]);
        assert_eq!(headers(&msgs[0]), expected(&of_live));
        let mut of_replay = common;
        of_replay.extend([
            ("walle-idempotency-key", key.as_str()),
            ("walle-replay-id", "rp-7"),
            ("walle-replay-epoch", "5"),
            ("walle-replay-of", live_key.as_str()),
        ]);
        assert_eq!(headers(&msgs[1]), expected(&of_replay));
        let payload: serde_json::Value = serde_json::from_slice(&msgs[1].payload).unwrap();
        assert_eq!(
            payload["replay"],
            serde_json::json!({"id": "rp-7", "of": live_key, "epoch": 5})
        );
        assert_eq!(payload["idempotency_key"], key);
        assert_eq!(payload["offset"], 41);
    }

    /// The scope of a replay is one subject token, taken as it is: `~` is legal in one, and no
    /// pipeline id holds it. So a replay's markers are not under the pipeline's subjects.
    #[test]
    fn a_replay_scope_names_markers_of_its_own() {
        use crate::subject::valid_subject;
        use walle_core::replay::{ReplayId, replay_scope};
        let scope = replay_scope("orders", &ReplayId::of(7, 0x4f2a_9c1e));
        NatsTransactionalSink::new(&scope, config(serde_json::json!({}))).unwrap();
        let marker = marker_subject("walle.offsets", &scope, 0);
        assert_eq!(marker, "walle.offsets.orders~rp-7-4f2a9c1e.0");
        valid_subject(&marker).unwrap();
        assert!(subject_matches("walle.offsets.>", &marker));
        assert!(subject_matches(
            "walle.offsets.orders~rp-7-4f2a9c1e.*",
            &marker
        ));
        for other in ["walle.offsets.orders.*", "walle.offsets.orders~rp-7.*"] {
            assert!(!subject_matches(other, &marker), "{other}");
        }
        // A replay's marker subject is at most 32 bytes longer than the pipeline's.
        let long = "p".repeat(900);
        let scope = replay_scope(&long, &ReplayId::of(i64::MAX as u64, u32::MAX));
        let marker = marker_subject("walle.offsets", &scope, u32::MAX);
        let live = marker_subject("walle.offsets", &long, u32::MAX);
        assert_eq!(marker.len() - live.len(), 32);
        valid_subject(&marker).unwrap();
    }

    #[tokio::test]
    async fn open_without_a_server_is_retryable() {
        let sink = NatsTransactionalSink::new(
            "p",
            config(serde_json::json!({ "connect_timeout_ms": 200 })),
        )
        .unwrap();
        let e = sink.open(0).await.err().expect("no server");
        assert_eq!(e.class, ErrorClass::Retryable);
    }
}
