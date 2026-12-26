//! Message mapping: subject, payload v1 body and headers of one change. Pure functions: no
//! connection, no server.

use async_nats::header::{NATS_EXPECTED_STREAM, NATS_MESSAGE_ID};
use async_nats::{HeaderMap, HeaderName, HeaderValue};
use bytes::Bytes;
use walle_core::payload::{
    ChangeV1, HEADER_BACKFILL_ID, HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_ORIGIN,
    HEADER_OUTPUT_INDEX, HEADER_PAYLOAD_VERSION, HEADER_SCHEMA_VERSION, HEADER_SOURCE,
    HEADER_TRACEPARENT, hex,
};
use walle_core::sink::{Fencing, SinkError, delivery_headers};
use walle_core::{Change, Op, Origin};

use crate::subject::{SubjectTemplate, valid_subject};

/// One change as a NATS message.
#[derive(Debug)]
pub(crate) struct Encoded {
    pub subject: String,
    pub headers: HeaderMap,
    pub payload: Bytes,
}

/// What `encode` adds to the walle headers, and the limits it checks.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EncodeOptions<'a> {
    /// Add `Nats-Msg-Id` (the hex idempotency key). Off inside atomic batches.
    pub msg_id: bool,
    /// Add `Nats-Expected-Stream`.
    pub expected_stream: Option<&'a str>,
    /// Refuse a subject at or under this prefix (the `exactly_once` offsets subjects).
    pub reserved_prefix: Option<&'a str>,
    /// The server's `max_payload`: the encoded message must not exceed it.
    pub max_payload: usize,
    /// The fencing headers (`walle-pipeline`, `walle-partition`, `walle-epoch`) and offset of a
    /// fenced delivery. `None`: no fencing headers and no `offset`. A replayed change carries
    /// `walle-replay-id` in place of `walle-epoch` (also with `None`), then
    /// `walle-replay-epoch` and `walle-replay-of`.
    pub fencing: Option<Fencing<'a>>,
}

fn fatal(message: impl Into<String>) -> SinkError {
    SinkError::fatal(message)
}

/// The payload `op` string (serde's snake_case name of `op`), without serializing.
fn op_name(op: Op) -> &'static str {
    match op {
        Op::Insert => "insert",
        Op::Update => "update",
        Op::Delete => "delete",
        Op::Truncate => "truncate",
        Op::Message => "message",
        Op::Read => "read",
    }
}

/// Whether `subject` is `prefix` or under it (at a token boundary).
pub(crate) fn under_prefix(subject: &str, prefix: &str) -> bool {
    subject == prefix
        || subject
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('.'))
}

/// Add a header whose name is a walle constant. A value with CR or LF is `Fatal`.
fn add(headers: &mut HeaderMap, name: &'static str, value: String) -> Result<(), SinkError> {
    let value = HeaderValue::try_from(value)
        .map_err(|_| fatal(format!("header {name}: the value contains CR or LF")))?;
    headers.insert(HeaderName::from_static(name), value);
    Ok(())
}

/// A `route.headers` name: visible ASCII without `:`, not one walle owns (`walle-*`, `nats-*`,
/// `traceparent`; `Nats-*` headers would change JetStream semantics).
fn check_route_header_name(name: &str) -> Result<(), SinkError> {
    if name.is_empty() || name.contains(|c: char| !c.is_ascii_graphic() || c == ':') {
        return Err(fatal(format!(
            "header name {name:?} is not valid (visible ASCII without ':')"
        )));
    }
    let lower = name.to_ascii_lowercase();
    if lower.starts_with("walle-") || lower.starts_with("nats-") || lower == HEADER_TRACEPARENT {
        return Err(fatal(format!("header {name} is set by walle or NATS")));
    }
    Ok(())
}

/// Map `c` to a message: subject from `route.subject` or `template`, the payload v1 object as the
/// body, and headers: the walle headers, `Nats-Msg-Id`, `Nats-Expected-Stream`, `traceparent`,
/// then `route.headers`. A [`HeaderMap`] is unordered; this is the order they are added in.
/// Everything that can never be published is `Fatal`: an illegal subject or header, a subject
/// under the reserved prefix, a message over `max_payload`.
pub(crate) fn encode(
    template: &SubjectTemplate,
    c: &Change,
    traceparent: Option<&str>,
    opts: EncodeOptions<'_>,
) -> Result<Encoded, SinkError> {
    let subject = match c.route.as_deref().and_then(|r| r.text("subject")) {
        Some(s) => {
            valid_subject(s)
                .map_err(|reason| fatal(format!("route subject {s:?} is not valid: {reason}")))?;
            s.to_owned()
        }
        None => template.render(c)?.into_owned(),
    };
    if let Some(prefix) = opts.reserved_prefix
        && under_prefix(&subject, prefix)
    {
        return Err(fatal(format!(
            "subject {subject:?} is under {prefix:?}, which walle keeps for its offset markers"
        )));
    }
    let payload = Bytes::from(
        serde_json::to_vec(&ChangeV1::with_offset(
            c,
            opts.fencing.and_then(|f| f.offset),
        ))
        .map_err(|e| fatal(format!("cannot encode change as payload v1: {e}")))?,
    );

    let idempotency_key = hex(&c.idempotency_key());
    let mut headers = HeaderMap::new();
    add(
        &mut headers,
        HEADER_IDEMPOTENCY_KEY,
        idempotency_key.clone(),
    )?;
    add(
        &mut headers,
        HEADER_SCHEMA_VERSION,
        c.schema_version.to_string(),
    )?;
    add(&mut headers, HEADER_OP, op_name(c.op).to_owned())?;
    match &c.origin {
        Origin::Stream => add(&mut headers, HEADER_ORIGIN, "stream".into())?,
        Origin::Backfill { backfill_id, .. } => {
            add(&mut headers, HEADER_ORIGIN, "backfill".into())?;
            add(&mut headers, HEADER_BACKFILL_ID, backfill_id.clone())?;
        }
    }
    add(&mut headers, HEADER_SOURCE, c.source_id.0.clone())?;
    add(&mut headers, HEADER_PAYLOAD_VERSION, "1".into())?;
    for (name, value) in delivery_headers(c, opts.fencing) {
        add(&mut headers, name, value)?;
    }
    if c.output_index > 0 {
        add(
            &mut headers,
            HEADER_OUTPUT_INDEX,
            c.output_index.to_string(),
        )?;
    }
    if opts.msg_id {
        headers.insert(NATS_MESSAGE_ID, idempotency_key.as_str());
    }
    if let Some(stream) = opts.expected_stream {
        let value =
            HeaderValue::try_from(stream).map_err(|_| fatal("stream name contains CR or LF"))?;
        headers.insert(NATS_EXPECTED_STREAM, value);
    }
    if let Some(tp) = traceparent {
        add(&mut headers, HEADER_TRACEPARENT, tp.to_owned())?;
    }
    if let Some(extra) = c.route.as_deref().and_then(|r| r.map("headers")) {
        for (name, value) in extra {
            check_route_header_name(name)?;
            let name = HeaderName::try_from(name.as_str())
                .map_err(|_| fatal(format!("header name {name:?} is not valid")))?;
            let value = HeaderValue::try_from(value.as_str())
                .map_err(|_| fatal(format!("header {name}: the value contains CR or LF")))?;
            headers.insert(name, value);
        }
    }

    let encoded = Encoded {
        subject,
        headers,
        payload,
    };
    let size = encoded_len(&encoded);
    if size > opts.max_payload {
        return Err(fatal(format!(
            "message for subject {:?} is {size} bytes (headers and payload), over the server's \
             max_payload of {}",
            encoded.subject, opts.max_payload
        )));
    }
    Ok(encoded)
}

/// The size the server counts against `max_payload`: the header block as async-nats sends it
/// (`NATS/1.0\r\n`, then `name: value\r\n` per header value, then `\r\n`) plus the payload.
pub(crate) fn encoded_len(e: &Encoded) -> usize {
    let mut len = b"NATS/1.0\r\n".len() + b"\r\n".len() + e.payload.len();
    for (name, values) in e.headers.iter() {
        let name_len = <HeaderName as AsRef<str>>::as_ref(name).len();
        for value in values {
            len += name_len + b": ".len() + value.as_str().len() + b"\r\n".len();
        }
    }
    len
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use walle_core::sink::ErrorClass;
    use walle_core::{Route, RouteValue};
    use walle_testkit::change;

    const OPTS: EncodeOptions<'static> = EncodeOptions {
        msg_id: false,
        expected_stream: None,
        reserved_prefix: None,
        max_payload: 1 << 20,
        fencing: None,
    };

    fn fatal_msg(e: SinkError) -> String {
        assert_eq!(e.class, ErrorClass::Fatal);
        e.message
    }

    fn template() -> SubjectTemplate {
        SubjectTemplate::parse("cdc.{table}").unwrap()
    }

    fn header<'a>(e: &'a Encoded, name: &str) -> Option<&'a str> {
        e.headers.get(name).map(HeaderValue::as_str)
    }

    fn routed(fields: &[(&str, RouteValue)]) -> Change {
        let mut c = change("main", 1, 7);
        c.route = Some(Arc::new(Route(
            fields
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.clone()))
                .collect(),
        )));
        c
    }

    fn headers_map(pairs: &[(&str, &str)]) -> RouteValue {
        RouteValue::Map(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        )
    }

    /// The walle headers of a stream change and of a backfill row, as the Kafka sink sends them
    /// (the same names and values).
    #[test]
    fn headers_match_kafka() {
        let mut c = change("main", 1, 7);
        c.op = Op::Update;
        c.schema_version = 3;
        let e = encode(&template(), &c, None, OPTS).unwrap();
        let expected = [
            ("walle-idempotency-key", hex(&c.idempotency_key())),
            ("walle-schema-version", "3".into()),
            ("walle-op", "update".into()),
            ("walle-origin", "stream".into()),
            ("walle-source", "main".into()),
            ("walle-payload-version", "1".into()),
        ];
        assert_eq!(e.headers.len(), expected.len());
        for (name, value) in &expected {
            assert_eq!(header(&e, name), Some(value.as_str()), "{name}");
        }
        assert_eq!(header(&e, "walle-idempotency-key").unwrap().len(), 32);

        let mut c = change("main", 1, 7);
        c.op = Op::Read;
        c.origin = Origin::Backfill {
            backfill_id: "bf-1".into(),
            pipelines: None,
        };
        let e = encode(&template(), &c, None, OPTS).unwrap();
        assert_eq!(e.headers.len(), 7);
        assert_eq!(header(&e, "walle-op"), Some("read"));
        assert_eq!(header(&e, "walle-origin"), Some("backfill"));
        assert_eq!(header(&e, "walle-backfill-id"), Some("bf-1"));
    }

    #[test]
    fn op_name_matches_serde() {
        for op in [
            Op::Insert,
            Op::Update,
            Op::Delete,
            Op::Truncate,
            Op::Message,
            Op::Read,
        ] {
            assert_eq!(
                serde_json::to_value(op).unwrap(),
                serde_json::json!(op_name(op)),
                "{op:?}"
            );
        }
    }

    #[test]
    fn payload_is_payload_v1() {
        let c = change("main", 1, 7);
        let e = encode(&template(), &c, None, OPTS).unwrap();
        assert_eq!(
            e.payload.as_ref(),
            serde_json::to_vec(&ChangeV1::new(&c)).unwrap()
        );
        let v: serde_json::Value = serde_json::from_slice(&e.payload).unwrap();
        assert!(v.is_object());
    }

    #[test]
    fn traceparent_header_when_given() {
        let c = change("main", 1, 7);
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let e = encode(&template(), &c, Some(tp), OPTS).unwrap();
        assert_eq!(header(&e, "traceparent"), Some(tp));
        let e = encode(&template(), &c, None, OPTS).unwrap();
        assert_eq!(header(&e, "traceparent"), None);
    }

    #[test]
    fn fenced_message_carries_pipeline_partition_epoch_and_offset() {
        let c = change("main", 1, 7);
        let plain = encode(&template(), &c, None, OPTS).unwrap();
        assert_eq!(header(&plain, "walle-pipeline"), None);
        assert_eq!(header(&plain, "walle-partition"), None);
        assert_eq!(header(&plain, "walle-epoch"), None);
        let v: serde_json::Value = serde_json::from_slice(&plain.payload).unwrap();
        assert!(v.get("offset").is_none());

        let opts = EncodeOptions {
            fencing: Some(Fencing {
                replay: None,
                pipeline: "hooks",
                partition: 3,
                epoch: 9,
                offset: Some(41),
            }),
            ..OPTS
        };
        let e = encode(&template(), &c, None, opts).unwrap();
        assert_eq!(header(&e, "walle-pipeline"), Some("hooks"));
        assert_eq!(header(&e, "walle-partition"), Some("3"));
        assert_eq!(header(&e, "walle-epoch"), Some("9"));
        let v: serde_json::Value = serde_json::from_slice(&e.payload).unwrap();
        assert_eq!(
            v,
            serde_json::to_value(ChangeV1::with_offset(&c, Some(41))).unwrap()
        );
        assert_eq!(v["offset"], 41);
        // Every other header is unchanged.
        assert_eq!(e.headers.len(), plain.headers.len() + 3);

        // A missing offset is omitted; the headers stay.
        let opts = EncodeOptions {
            fencing: Some(Fencing {
                replay: None,
                pipeline: "hooks",
                partition: 3,
                epoch: 9,
                offset: None,
            }),
            ..OPTS
        };
        let e = encode(&template(), &c, None, opts).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&e.payload).unwrap();
        assert!(v.get("offset").is_none());
        assert_eq!(header(&e, "walle-epoch"), Some("9"));
    }

    #[test]
    fn output_index_header_only_when_fanned() {
        let mut c = change("main", 1, 7);
        let opts = EncodeOptions {
            fencing: Some(Fencing {
                replay: None,
                pipeline: "hooks",
                partition: 3,
                epoch: 9,
                offset: Some(41),
            }),
            ..OPTS
        };
        c.output_index = 0;
        let plain = encode(&template(), &c, None, opts).unwrap();
        assert_eq!(header(&plain, "walle-output-index"), None);
        c.output_index = 3;
        let e = encode(&template(), &c, None, opts).unwrap();
        assert_eq!(header(&e, "walle-output-index"), Some("3"));
        assert_eq!(e.headers.len(), plain.headers.len() + 1);
        // Unfenced messages carry it too.
        let e = encode(&template(), &c, None, OPTS).unwrap();
        assert_eq!(header(&e, "walle-output-index"), Some("3"));
    }

    #[test]
    fn msg_id_is_idempotency_hex() {
        let c = change("main", 1, 7);
        let opts = EncodeOptions {
            msg_id: true,
            ..OPTS
        };
        let e = encode(&template(), &c, None, opts).unwrap();
        let id = header(&e, "Nats-Msg-Id").unwrap();
        assert_eq!(id, hex(&c.idempotency_key()));
        assert_eq!(id.len(), 32);
        assert_eq!(header(&e, "walle-idempotency-key"), Some(id));
        let e = encode(&template(), &c, None, OPTS).unwrap();
        assert_eq!(header(&e, "Nats-Msg-Id"), None);
    }

    #[test]
    fn expected_stream_header_when_set() {
        let c = change("main", 1, 7);
        let opts = EncodeOptions {
            expected_stream: Some("CDC"),
            ..OPTS
        };
        let e = encode(&template(), &c, None, opts).unwrap();
        assert_eq!(header(&e, "Nats-Expected-Stream"), Some("CDC"));
        let e = encode(&template(), &c, None, OPTS).unwrap();
        assert_eq!(header(&e, "Nats-Expected-Stream"), None);
    }

    #[test]
    fn route_subject_overrides_template() {
        let c = routed(&[("subject", RouteValue::Text("r6.a".into()))]);
        assert_eq!(encode(&template(), &c, None, OPTS).unwrap().subject, "r6.a");
        let c = routed(&[("headers", headers_map(&[("x", "1")]))]);
        assert_eq!(
            encode(&template(), &c, None, OPTS).unwrap().subject,
            "cdc.t"
        );
    }

    #[test]
    fn route_subject_invalid_is_fatal() {
        let c = routed(&[("subject", RouteValue::Text("bad subject".into()))]);
        let msg = fatal_msg(encode(&template(), &c, None, OPTS).unwrap_err());
        assert!(msg.contains("bad subject"), "{msg}");
    }

    #[test]
    fn route_subject_under_reserved_prefix_is_fatal() {
        let opts = EncodeOptions {
            reserved_prefix: Some("walle.offsets"),
            ..OPTS
        };
        for subject in ["walle.offsets.p.0", "walle.offsets"] {
            let c = routed(&[("subject", RouteValue::Text(subject.into()))]);
            let msg = fatal_msg(encode(&template(), &c, None, opts).unwrap_err());
            assert!(
                msg.contains(subject) && msg.contains("walle.offsets"),
                "{msg}"
            );
        }
        // Not a token boundary: allowed.
        let c = routed(&[("subject", RouteValue::Text("walle.offsetsx.p".into()))]);
        assert!(encode(&template(), &c, None, opts).is_ok());
    }

    #[test]
    fn route_headers_added() {
        let c = routed(&[("headers", headers_map(&[("x-a", "1"), ("x-b", "2")]))]);
        let e = encode(&template(), &c, None, OPTS).unwrap();
        assert_eq!(header(&e, "x-a"), Some("1"));
        assert_eq!(header(&e, "x-b"), Some("2"));
        assert_eq!(e.headers.len(), 8);
    }

    #[test]
    fn header_injection_is_fatal() {
        let c = routed(&[("headers", headers_map(&[("x-a", "a\r\nNats-Rollup: all")]))]);
        fatal_msg(encode(&template(), &c, None, OPTS).unwrap_err());
        for name in [
            "Nats-Rollup",
            "nats-ttl",
            "walle-op",
            "traceparent",
            "bad:name",
            "",
        ] {
            let c = routed(&[("headers", headers_map(&[(name, "x")]))]);
            fatal_msg(encode(&template(), &c, None, OPTS).unwrap_err());
        }
    }

    #[test]
    fn fencing_headers_are_reserved_for_routes() {
        use walle_core::payload::{HEADER_EPOCH, HEADER_PARTITION, HEADER_PIPELINE};
        for name in [
            HEADER_PIPELINE,
            HEADER_PARTITION,
            HEADER_EPOCH,
            "Walle-Pipeline",
            "Walle-Partition",
            "WALLE-EPOCH",
        ] {
            let c = routed(&[("headers", headers_map(&[(name, "1")]))]);
            let msg = fatal_msg(encode(&template(), &c, None, OPTS).unwrap_err());
            assert_eq!(msg, format!("header {name} is set by walle or NATS"));
        }
    }

    #[test]
    fn oversize_is_fatal() {
        let c = change("main", 1, 7);
        let e = encode(&template(), &c, None, OPTS).unwrap();
        let size = encoded_len(&e);
        let at_limit = EncodeOptions {
            max_payload: size,
            ..OPTS
        };
        assert!(encode(&template(), &c, None, at_limit).is_ok());
        let over = EncodeOptions {
            max_payload: size - 1,
            ..OPTS
        };
        let msg = fatal_msg(encode(&template(), &c, None, over).unwrap_err());
        assert!(
            msg.contains(&size.to_string()) && msg.contains(&(size - 1).to_string()),
            "{msg}"
        );
    }

    #[test]
    fn encoded_len_matches_wire_block() {
        let c = routed(&[("headers", headers_map(&[("x-a", "1")]))]);
        let opts = EncodeOptions {
            msg_id: true,
            expected_stream: Some("CDC"),
            ..OPTS
        };
        let e = encode(&template(), &c, Some("tp"), opts).unwrap();
        let mut block = String::from("NATS/1.0\r\n");
        for (name, values) in e.headers.iter() {
            for v in values {
                block.push_str(&format!("{name}: {}\r\n", v.as_str()));
            }
        }
        block.push_str("\r\n");
        assert_eq!(encoded_len(&e), block.len() + e.payload.len());
    }

    #[test]
    fn route_headers_cannot_set_replay_names() {
        for name in ["walle-replay-id", "Walle-Replay-Epoch", "WALLE-REPLAY-OF"] {
            assert!(check_route_header_name(name).is_err(), "{name}");
        }
    }
}
