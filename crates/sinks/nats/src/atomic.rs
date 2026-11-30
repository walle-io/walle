//! The JetStream atomic batch publish (ADR-50), written against the protocol: async-nats 0.53 has
//! the header names but no batch API.
//!
//! - Message 1 is a request with `Nats-Batch-Id` and `Nats-Batch-Sequence: 1`; the server replies
//!   with an empty ack, or an error when it rejects the batch.
//! - Messages 2..n-1 are plain publishes with the next sequence and no reply subject.
//! - Message n is a request with `Nats-Batch-Commit: 1`; the server stores the whole batch at once
//!   and replies with one PubAck (`seq` is the last message's, `count` the batch size), or an
//!   error and stores nothing. A single-message batch is one request carrying both.
//!
//! The server abandons a batch idle for 10 s, so an interrupted batch is never stored partially.

use std::time::Duration;

use async_nats::header::{
    NATS_BATCH_COMMIT, NATS_BATCH_COMMIT_FINAL, NATS_BATCH_ID, NATS_BATCH_SEQUENCE,
};
use async_nats::{Client, HeaderMap, Request, RequestErrorKind};
use bytes::Bytes;
use serde::Deserialize;

/// The most messages one atomic batch may hold (the server's limit, error 10199).
pub const MAX_BATCH: usize = 1000;

/// The length of a batch id: a v4 UUID as 32 hex characters.
const BATCH_ID_LEN: usize = 32;

/// The decimal digits of `n`.
const fn digits(mut n: usize) -> usize {
    let mut d = 1;
    while n >= 10 {
        n /= 10;
        d += 1;
    }
    d
}

/// One header line as sent: `name: value\r\n`.
const fn header_line(name: &str, value_len: usize) -> usize {
    name.len() + ": ".len() + value_len + "\r\n".len()
}

/// The most bytes [`publish_atomic`] adds to one message's header block, in the worst case:
/// `Nats-Batch-Id` (a [`BATCH_ID_LEN`]-character id), `Nats-Batch-Sequence` (at most the digits
/// of [`MAX_BATCH`]) and `Nats-Batch-Commit` (only on the last message; counted for every
/// message). A message's own headers plus this must fit every size limit. The names are the
/// async-nats constants' (checked by a test).
pub const BATCH_HEADER_OVERHEAD: usize = header_line("Nats-Batch-Id", BATCH_ID_LEN)
    + header_line("Nats-Batch-Sequence", digits(MAX_BATCH))
    + header_line("Nats-Batch-Commit", NATS_BATCH_COMMIT_FINAL.len());

/// `JSStreamWrongLastSequenceErrF`: an `Nats-Expected-Last-*` check failed.
const WRONG_LAST_SEQUENCE: u64 = 10071;

// The types are `pub` in this private module so that `testing` can re-export them; to the rest
// of the crate they are crate-visible like the functions.

/// One message of an atomic batch. The batch headers are added by [`publish_atomic`].
#[derive(Clone, Debug)]
pub struct AtomicMsg {
    pub subject: String,
    pub headers: HeaderMap,
    pub payload: Bytes,
}

/// The commit's PubAck.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AtomicAck {
    pub stream: String,
    /// The stream sequence of the batch's last message.
    pub last_seq: u64,
    /// The number of messages stored.
    pub count: u64,
}

/// Why an atomic batch failed, and whether it may be stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AtomicError {
    /// The server rejected the batch; it is not stored.
    Server {
        code: u16,
        err_code: u64,
        description: String,
    },
    /// 10071: an expected last sequence did not hold; the batch is not stored.
    WrongLastSequence(String),
    /// No commit reply, or the connection was lost after the first message was accepted; the
    /// batch may be stored.
    Unknown(String),
    /// Failed before the first message was accepted; the batch is not stored.
    Transport(String),
}

impl std::fmt::Display for AtomicError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AtomicError::Server {
                code,
                err_code,
                description,
            } => write!(
                f,
                "nats rejected the atomic batch ({code}, {err_code}): {description}"
            ),
            AtomicError::WrongLastSequence(d) => {
                write!(f, "nats atomic batch: wrong last sequence: {d}")
            }
            AtomicError::Unknown(d) => write!(f, "nats atomic batch outcome unknown: {d}"),
            AtomicError::Transport(d) => write!(f, "nats atomic batch not sent: {d}"),
        }
    }
}

impl std::error::Error for AtomicError {}

/// A JetStream reply: a PubAck or an API error.
#[derive(Deserialize)]
struct Reply {
    #[serde(default)]
    error: Option<ApiError>,
    #[serde(default)]
    stream: String,
    #[serde(default)]
    seq: u64,
    #[serde(default)]
    batch: Option<String>,
    #[serde(default)]
    count: Option<u64>,
}

#[derive(Deserialize)]
struct ApiError {
    code: u16,
    #[serde(default)]
    err_code: u64,
    #[serde(default)]
    description: String,
}

impl From<ApiError> for AtomicError {
    fn from(e: ApiError) -> Self {
        if e.err_code == WRONG_LAST_SEQUENCE {
            AtomicError::WrongLastSequence(e.description)
        } else {
            AtomicError::Server {
                code: e.code,
                err_code: e.err_code,
                description: e.description,
            }
        }
    }
}

/// Publish `msgs` (1 to [`MAX_BATCH`]) as one atomic batch, all within `timeout`.
pub(crate) async fn publish_atomic(
    client: &Client,
    msgs: Vec<AtomicMsg>,
    timeout: Duration,
) -> Result<AtomicAck, AtomicError> {
    publish_atomic_with(client, msgs, timeout, None).await
}

/// [`publish_atomic`], or with `stop_after: Some(n)` (tests only) the first `n` messages without
/// a commit, ending in `Unknown`, as a writer that dies mid-batch would.
pub(crate) async fn publish_atomic_with(
    client: &Client,
    msgs: Vec<AtomicMsg>,
    timeout: Duration,
    stop_after: Option<usize>,
) -> Result<AtomicAck, AtomicError> {
    debug_assert!(
        (1..=MAX_BATCH).contains(&msgs.len()),
        "an atomic batch holds 1 to {MAX_BATCH} messages, not {}",
        msgs.len()
    );
    if !(1..=MAX_BATCH).contains(&msgs.len()) {
        return Err(AtomicError::Transport(format!(
            "an atomic batch holds 1 to {MAX_BATCH} messages, not {}",
            msgs.len()
        )));
    }
    let mut maybe_stored = false;
    let sent =
        tokio::time::timeout(timeout, send(client, msgs, stop_after, &mut maybe_stored)).await;
    match sent {
        Ok(result) => result,
        Err(_) if maybe_stored => Err(AtomicError::Unknown(format!(
            "no commit reply within {timeout:?}"
        ))),
        Err(_) => Err(AtomicError::Transport(format!(
            "the first message was not accepted within {timeout:?}"
        ))),
    }
}

async fn send(
    client: &Client,
    msgs: Vec<AtomicMsg>,
    stop_after: Option<usize>,
    maybe_stored: &mut bool,
) -> Result<AtomicAck, AtomicError> {
    let id = uuid::Uuid::new_v4().simple().to_string();
    debug_assert_eq!(id.len(), BATCH_ID_LEN);
    let n = msgs.len();
    let stop = stop_after.map_or(n, |s| s.clamp(1, n));
    // The failure of a step after message 1 was accepted: the batch may be stored.
    let unknown = |what: &str, e: &dyn std::fmt::Display| {
        AtomicError::Unknown(format!("{what} of batch {id}: {e}"))
    };
    for (i, mut m) in msgs.into_iter().enumerate().take(stop) {
        let seq = i + 1;
        m.headers.insert(NATS_BATCH_ID, id.as_str());
        m.headers
            .insert(NATS_BATCH_SEQUENCE, seq.to_string().as_str());
        let commit = seq == n && stop_after.is_none();
        if commit {
            m.headers.insert(NATS_BATCH_COMMIT, NATS_BATCH_COMMIT_FINAL);
        }
        if seq == 1 || commit {
            let accepted_before = *maybe_stored;
            if commit {
                // From here on the server may store the batch (with n == 1, message 1 is the
                // commit), so an expiry is `Unknown`.
                *maybe_stored = true;
            }
            let request = Request::new()
                .headers(m.headers)
                .payload(m.payload)
                .timeout(None);
            let reply = client.send_request(m.subject, request).await.map_err(|e| {
                request_error(e.kind(), commit, accepted_before)(format!(
                    "message {seq} of batch {id}: {e}"
                ))
            })?;
            if commit {
                return commit_ack(&reply.payload, &id, n).map_err(|e| match e {
                    // A commit reply that is not this batch's PubAck says nothing about the
                    // outcome.
                    ReplyError::Malformed(d) => unknown("commit reply", &d),
                    ReplyError::Api(e) => e.into(),
                });
            }
            first_accepted_or_error(&reply.payload)?;
            *maybe_stored = true;
        } else {
            client
                .publish_with_headers(m.subject, m.headers, m.payload)
                .await
                .map_err(|e| unknown(&format!("message {seq}"), &e))?;
            if seq == n - 1 || seq == stop {
                // The commit is a request, which flushes too; this surfaces a lost connection
                // before the commit is sent.
                client.flush().await.map_err(|e| unknown("flush", &e))?;
            }
        }
    }
    Err(AtomicError::Unknown(format!(
        "test hook: batch {id} stopped after message {stop}"
    )))
}

/// The class of a failed request: `Transport` when the batch cannot be stored, else `Unknown`.
///
/// - After message 1 was accepted, any failure is `Unknown`.
/// - An invalid subject or an oversize message is rejected before it is sent, and no responders
///   is the server's answer that no stream took it: `Transport`, even on the commit.
/// - Any other failure on the commit (with `n == 1`, message 1) may come after the server stored
///   it: `Unknown`. On message 1 of a longer batch it is `Transport`: no commit follows.
fn request_error(
    kind: RequestErrorKind,
    commit: bool,
    accepted_before: bool,
) -> fn(String) -> AtomicError {
    match kind {
        _ if accepted_before => AtomicError::Unknown,
        RequestErrorKind::InvalidSubject
        | RequestErrorKind::MaxPayloadExceeded
        | RequestErrorKind::NoResponders => AtomicError::Transport,
        _ if commit => AtomicError::Unknown,
        _ => AtomicError::Transport,
    }
}

enum ReplyError {
    Api(ApiError),
    Malformed(String),
}

/// Message 1's reply: empty when the server accepted it, else an error.
fn first_accepted_or_error(payload: &[u8]) -> Result<(), AtomicError> {
    if payload.is_empty() {
        return Ok(());
    }
    match serde_json::from_slice::<Reply>(payload) {
        Ok(Reply { error: Some(e), .. }) => Err(e.into()),
        Ok(_) => Ok(()),
        Err(e) => Err(AtomicError::Transport(format!(
            "unexpected reply to message 1: {e}: {}",
            String::from_utf8_lossy(payload)
        ))),
    }
}

/// The commit's reply: the PubAck of batch `id` of `n` messages, or an error.
fn commit_ack(payload: &[u8], id: &str, n: usize) -> Result<AtomicAck, ReplyError> {
    let reply: Reply = serde_json::from_slice(payload)
        .map_err(|e| ReplyError::Malformed(format!("{e}: {}", String::from_utf8_lossy(payload))))?;
    if let Some(e) = reply.error {
        return Err(ReplyError::Api(e));
    }
    match reply.count {
        Some(count)
            if count == n as u64
                && reply.batch.as_deref() == Some(id)
                && !reply.stream.is_empty()
                && reply.seq != 0 =>
        {
            Ok(AtomicAck {
                stream: reply.stream,
                last_seq: reply.seq,
                count,
            })
        }
        _ => Err(ReplyError::Malformed(format!(
            "not the PubAck of batch {id} of {n} messages: {}",
            String::from_utf8_lossy(payload)
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The headers `send` adds to the largest message of the largest batch take exactly
    /// `BATCH_HEADER_OVERHEAD` bytes.
    #[test]
    fn batch_header_overhead_is_the_worst_case() {
        let mut headers = HeaderMap::new();
        let id = uuid::Uuid::new_v4().simple().to_string();
        headers.insert(NATS_BATCH_ID, id.as_str());
        headers.insert(NATS_BATCH_SEQUENCE, MAX_BATCH.to_string().as_str());
        headers.insert(NATS_BATCH_COMMIT, NATS_BATCH_COMMIT_FINAL);
        let mut added = 0;
        for (name, values) in headers.iter() {
            let name: &str = name.as_ref();
            for v in values {
                added += format!("{name}: {}\r\n", v.as_str()).len();
            }
        }
        assert_eq!(added, BATCH_HEADER_OVERHEAD);
        assert_eq!(BATCH_HEADER_OVERHEAD, 98);
        assert_eq!(digits(9), 1);
        assert_eq!(digits(10), 2);
        assert_eq!(digits(1000), 4);
    }

    #[test]
    fn commit_ack_parses_a_pub_ack() {
        let ack = commit_ack(br#"{"stream":"S","seq":42,"batch":"b","count":3}"#, "b", 3)
            .ok()
            .unwrap();
        assert_eq!(
            ack,
            AtomicAck {
                stream: "S".into(),
                last_seq: 42,
                count: 3
            }
        );
    }

    #[test]
    fn wrong_last_sequence_has_its_own_variant() {
        let Err(ReplyError::Api(e)) = commit_ack(
            br#"{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 3"}}"#,
            "b",
            1,
        ) else {
            panic!("expected an API error");
        };
        assert_eq!(
            AtomicError::from(e),
            AtomicError::WrongLastSequence("wrong last sequence: 3".into())
        );
    }

    #[test]
    fn other_errors_are_server_errors() {
        let err = first_accepted_or_error(
            br#"{"error":{"code":400,"err_code":10174,"description":"atomic publish is disabled"}}"#,
        )
        .unwrap_err();
        assert_eq!(
            err,
            AtomicError::Server {
                code: 400,
                err_code: 10174,
                description: "atomic publish is disabled".into()
            }
        );
        assert_eq!(first_accepted_or_error(b""), Ok(()));
    }

    #[test]
    fn a_commit_reply_that_is_not_this_batch_pub_ack_is_malformed() {
        let malformed =
            |reply: &[u8]| matches!(commit_ack(reply, "b", 3), Err(ReplyError::Malformed(_)));
        assert!(malformed(b"nope"));
        assert!(malformed(b"{}"));
        // A plain PubAck, without `batch` and `count`.
        assert!(malformed(br#"{"stream":"S","seq":3}"#));
        // Another batch's PubAck, or a count other than the batch's size.
        assert!(malformed(
            br#"{"stream":"S","seq":3,"batch":"c","count":3}"#
        ));
        assert!(malformed(
            br#"{"stream":"S","seq":3,"batch":"b","count":2}"#
        ));
    }

    #[test]
    fn request_errors_are_unknown_once_the_batch_may_be_stored() {
        use RequestErrorKind::*;
        let class =
            |kind, commit, accepted_before| match request_error(kind, commit, accepted_before)(
                String::new(),
            ) {
                AtomicError::Transport(_) => "transport",
                AtomicError::Unknown(_) => "unknown",
                other => panic!("{other:?}"),
            };
        // Rejected before sending, or no stream took it.
        for kind in [InvalidSubject, MaxPayloadExceeded, NoResponders] {
            assert_eq!(class(kind, false, false), "transport", "{kind:?}");
            assert_eq!(class(kind, true, false), "transport", "{kind:?}");
            assert_eq!(class(kind, true, true), "unknown", "{kind:?}");
        }
        // Lost after sending: a single-message batch (message 1 is the commit) may be stored.
        for kind in [Other, TimedOut] {
            assert_eq!(class(kind, false, false), "transport", "{kind:?}");
            assert_eq!(class(kind, true, false), "unknown", "{kind:?}");
            assert_eq!(class(kind, true, true), "unknown", "{kind:?}");
        }
    }
}
