//! Record mapping: topic templates, Kafka key, payload v1 value and headers. Pure functions: no
//! producer, no broker.

use std::borrow::Cow;

use bytes::Bytes;
use walle_core::payload::{ChangeV1, HEADER_OUTPUT_INDEX, hex};
pub use walle_core::payload::{
    HEADER_BACKFILL_ID, HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_ORIGIN, HEADER_PAYLOAD_VERSION,
    HEADER_SCHEMA_VERSION, HEADER_SOURCE, HEADER_TRACEPARENT,
};
use walle_core::sink::{Fencing, SinkError, delivery_headers};
use walle_core::{Change, Op, Origin};

/// Kafka's topic name rule: 1 to 249 characters from `[A-Za-z0-9._-]`, not `.` or `..`.
pub fn valid_topic_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 249
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Lit(String),
    Source,
    Namespace,
    Table,
}

/// A topic template: literal text with `{source}`, `{namespace}` and `{table}` placeholders.
/// `{{` and `}}` produce literal braces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicTemplate {
    parts: Vec<Part>,
    /// The topic when the template has no placeholders (validated at parse).
    static_name: Option<String>,
}

fn fatal(message: impl Into<String>) -> SinkError {
    SinkError::fatal(message)
}

impl TopicTemplate {
    /// Parse a template. An unknown placeholder, an unbalanced brace or an illegal static topic
    /// name is `Fatal`.
    pub fn parse(s: &str) -> Result<TopicTemplate, SinkError> {
        let mut parts = Vec::new();
        let mut lit = String::new();
        let mut chars = s.chars().peekable();
        while let Some(ch) = chars.next() {
            match ch {
                '{' if chars.peek() == Some(&'{') => {
                    chars.next();
                    lit.push('{');
                }
                '}' if chars.peek() == Some(&'}') => {
                    chars.next();
                    lit.push('}');
                }
                '}' => {
                    return Err(fatal(format!(
                        "kafka topic template {s:?}: unbalanced '}}' (write '}}}}' for a literal brace)"
                    )));
                }
                '{' => {
                    let mut name = String::new();
                    let mut closed = false;
                    for c in chars.by_ref() {
                        if c == '}' {
                            closed = true;
                            break;
                        }
                        name.push(c);
                    }
                    if !closed {
                        return Err(fatal(format!(
                            "kafka topic template {s:?}: unbalanced '{{' (write '{{{{' for a literal brace)"
                        )));
                    }
                    let part = match name.as_str() {
                        "source" => Part::Source,
                        "namespace" => Part::Namespace,
                        "table" => Part::Table,
                        _ => {
                            return Err(fatal(format!(
                                "kafka topic template {s:?}: unknown placeholder {{{name}}} \
                                 (use {{source}}, {{namespace}} or {{table}})"
                            )));
                        }
                    };
                    if !lit.is_empty() {
                        parts.push(Part::Lit(std::mem::take(&mut lit)));
                    }
                    parts.push(part);
                }
                c => lit.push(c),
            }
        }
        if !lit.is_empty() {
            parts.push(Part::Lit(lit));
        }
        let static_name = if parts.iter().all(|p| matches!(p, Part::Lit(_))) {
            let name: String = parts
                .iter()
                .map(|p| match p {
                    Part::Lit(l) => l.as_str(),
                    _ => "",
                })
                .collect();
            if !valid_topic_name(&name) {
                return Err(illegal_topic(&name));
            }
            Some(name)
        } else {
            None
        };
        Ok(TopicTemplate { parts, static_name })
    }

    /// The topic for `c`: borrowed for a static topic. An illegal rendered name is `Fatal`.
    pub fn render(&self, c: &Change) -> Result<Cow<'_, str>, SinkError> {
        if let Some(name) = &self.static_name {
            return Ok(Cow::Borrowed(name));
        }
        let mut out = String::new();
        for part in &self.parts {
            match part {
                Part::Lit(l) => out.push_str(l),
                Part::Source => out.push_str(&c.source_id.0),
                Part::Namespace => out.push_str(&c.namespace),
                Part::Table => out.push_str(&c.table),
            }
        }
        if !valid_topic_name(&out) {
            return Err(illegal_topic(&out));
        }
        Ok(Cow::Owned(out))
    }
}

fn illegal_topic(name: &str) -> SinkError {
    fatal(format!(
        "kafka topic {name:?} is not a legal topic name (1-249 characters from [A-Za-z0-9._-], \
         not \".\" or \"..\")"
    ))
}

/// One change as a Kafka record.
pub(crate) struct Encoded {
    pub topic: String,
    pub key: Bytes,
    pub value: Vec<u8>,
    pub headers: Vec<(Cow<'static, str>, Vec<u8>)>,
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

/// Map `c` to a record: topic from `template`, key = the route's `key` when set (re-keying: its
/// UTF-8 bytes; an empty one is `Fatal`) else the group key, value = payload v1 object, and
/// the walle headers (the fencing headers `walle-pipeline`, `walle-partition` and `walle-epoch`
/// and the payload's `offset` when `fencing` is given, then `walle-output-index` when above 0,
/// then `traceparent` when given, then the
/// route's headers). Without `fencing` there are no fencing headers and no `offset`.
///
/// A replayed change carries `walle-replay-id` in place of `walle-epoch` (also without
/// `fencing`), followed by `walle-replay-epoch` and `walle-replay-of` ([`delivery_headers`]).
pub(crate) fn encode(
    template: &TopicTemplate,
    c: &Change,
    traceparent: Option<&str>,
    fencing: Option<Fencing<'_>>,
) -> Result<Encoded, SinkError> {
    let topic = match c.route.as_deref().and_then(|r| r.text("topic")) {
        Some(t) if valid_topic_name(t) => t.to_owned(),
        Some(t) => return Err(illegal_topic(t)),
        None => template.render(c)?.into_owned(),
    };
    // Only the record key changes; walle's own per-key order and failure logic keep using
    // `group_key()` (T3). An empty route key is an error, not a zero-length key (R15).
    let key = match c.route.as_deref().and_then(|r| r.text("key")) {
        Some("") => return Err(fatal("route key is empty")),
        Some(k) => Bytes::copy_from_slice(k.as_bytes()),
        None => c.group_key(),
    };
    let value = serde_json::to_vec(&ChangeV1::with_offset(c, fencing.and_then(|f| f.offset)))
        .map_err(|e| fatal(format!("cannot encode change as payload v1: {e}")))?;

    let mut headers: Vec<(Cow<'static, str>, Vec<u8>)> = vec![
        (
            Cow::Borrowed(HEADER_IDEMPOTENCY_KEY),
            hex(&c.idempotency_key()).into_bytes(),
        ),
        (
            Cow::Borrowed(HEADER_SCHEMA_VERSION),
            c.schema_version.to_string().into_bytes(),
        ),
        (Cow::Borrowed(HEADER_OP), op_name(c.op).as_bytes().to_vec()),
    ];
    match &c.origin {
        Origin::Stream => headers.push((Cow::Borrowed(HEADER_ORIGIN), b"stream".to_vec())),
        Origin::Backfill { backfill_id, .. } => {
            headers.push((Cow::Borrowed(HEADER_ORIGIN), b"backfill".to_vec()));
            headers.push((
                Cow::Borrowed(HEADER_BACKFILL_ID),
                backfill_id.clone().into_bytes(),
            ));
        }
    }
    headers.push((
        Cow::Borrowed(HEADER_SOURCE),
        c.source_id.0.clone().into_bytes(),
    ));
    headers.push((Cow::Borrowed(HEADER_PAYLOAD_VERSION), b"1".to_vec()));
    for (name, value) in delivery_headers(c, fencing) {
        headers.push((Cow::Borrowed(name), value.into_bytes()));
    }
    if c.output_index > 0 {
        headers.push((
            Cow::Borrowed(HEADER_OUTPUT_INDEX),
            c.output_index.to_string().into_bytes(),
        ));
    }
    if let Some(tp) = traceparent {
        headers.push((Cow::Borrowed(HEADER_TRACEPARENT), tp.as_bytes().to_vec()));
    }
    if let Some(extra) = c.route.as_deref().and_then(|r| r.map("headers")) {
        for (name, value) in extra {
            let lower = name.to_ascii_lowercase();
            if lower.starts_with("walle-") || lower == HEADER_TRACEPARENT {
                return Err(fatal(format!("header {name} is set by walle")));
            }
            headers.push((Cow::Owned(name.clone()), value.clone().into_bytes()));
        }
    }

    Ok(Encoded {
        topic,
        key,
        value,
        headers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use walle_core::sink::ErrorClass;
    use walle_core::{Route, RouteValue};
    use walle_testkit::change;

    fn fatal_msg(e: SinkError) -> String {
        assert_eq!(e.class, ErrorClass::Fatal);
        e.message
    }

    #[test]
    fn static_topic_borrows() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let c = change("main", 1, 1);
        assert!(matches!(t.render(&c).unwrap(), Cow::Borrowed("cdc")));
    }

    #[test]
    fn template_renders_placeholders() {
        let t = TopicTemplate::parse("{source}.{namespace}.{table}").unwrap();
        let mut c = change("main", 1, 1);
        c.table = "users".into();
        assert_eq!(t.render(&c).unwrap(), "main.public.users");
    }

    #[test]
    fn escaped_braces_make_an_illegal_static_topic() {
        // "a{{b}}" is the static name "a{b}", which Kafka rejects; named in the error.
        let msg = match TopicTemplate::parse("a{{b}}") {
            Err(e) => fatal_msg(e),
            Ok(t) => fatal_msg(t.render(&change("main", 1, 1)).unwrap_err()),
        };
        assert!(msg.contains("a{b}"), "{msg}");
    }

    #[test]
    fn unknown_placeholder_rejected_at_parse() {
        let msg = fatal_msg(TopicTemplate::parse("cdc.{schema}").unwrap_err());
        assert!(msg.contains("{schema}"), "{msg}");
        let msg = fatal_msg(TopicTemplate::parse("cdc.{table").unwrap_err());
        assert!(msg.contains("unbalanced"), "{msg}");
        let msg = fatal_msg(TopicTemplate::parse("cdc}").unwrap_err());
        assert!(msg.contains("unbalanced"), "{msg}");
    }

    #[test]
    fn illegal_rendered_topic_is_fatal() {
        let t = TopicTemplate::parse("cdc.{table}").unwrap();
        let mut c = change("main", 1, 1);
        c.table = "my table".into();
        let msg = fatal_msg(t.render(&c).unwrap_err());
        assert!(msg.contains("cdc.my table"), "{msg}");
        // encode propagates it.
        assert!(encode(&t, &c, None, None).is_err());
    }

    #[test]
    fn topic_name_rules() {
        for bad in [
            "".to_owned(),
            ".".into(),
            "..".into(),
            "a".repeat(250),
            "a/b".into(),
        ] {
            assert!(!valid_topic_name(&bad), "{bad:?}");
        }
        for good in ["a.b_c-D9".to_owned(), "a".repeat(249)] {
            assert!(valid_topic_name(&good), "{good:?}");
        }
    }

    #[test]
    fn key_is_group_key() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let c = change("main", 1, 7);
        assert_eq!(encode(&t, &c, None, None).unwrap().key, c.group_key());
    }

    #[test]
    fn record_key_from_route() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let c = routed(&[("key", RouteValue::Text("customer-42".into()))]);
        assert_eq!(encode(&t, &c, None, None).unwrap().key, &b"customer-42"[..]);
        // The group key is unchanged by the route: walle's own order keeps using it.
        assert_ne!(c.group_key(), &b"customer-42"[..]);
        // A route without a key keeps the group key.
        let c = routed(&[("topic", RouteValue::Text("r6.a".into()))]);
        assert_eq!(encode(&t, &c, None, None).unwrap().key, c.group_key());
        // An empty route key is that message's Fatal error, not a zero-length key (R15).
        let c = routed(&[("key", RouteValue::Text(String::new()))]);
        let err = encode(&t, &c, None, None).err().expect("empty key fails");
        assert_eq!(fatal_msg(err), "route key is empty");
    }

    #[test]
    fn value_is_payload_v1_object() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let c = change("main", 1, 7);
        let e = encode(&t, &c, None, None).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&e.value).unwrap();
        assert_eq!(v, serde_json::to_value(ChangeV1::new(&c)).unwrap());
        assert!(v.is_object());
    }

    fn h(name: &'static str, v: &str) -> (Cow<'static, str>, Vec<u8>) {
        (Cow::Borrowed(name), v.as_bytes().to_vec())
    }

    #[test]
    fn headers_for_stream_change() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let mut c = change("main", 1, 7);
        c.op = Op::Update;
        c.schema_version = 3;
        let e = encode(&t, &c, None, None).unwrap();
        assert_eq!(
            e.headers,
            vec![
                h(HEADER_IDEMPOTENCY_KEY, &hex(&c.idempotency_key())),
                h(HEADER_SCHEMA_VERSION, "3"),
                h(HEADER_OP, "update"),
                h(HEADER_ORIGIN, "stream"),
                h(HEADER_SOURCE, "main"),
                h(HEADER_PAYLOAD_VERSION, "1"),
            ]
        );
        assert_eq!(e.headers[0].1.len(), 32);
    }

    #[test]
    fn headers_for_backfill_row() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let mut c = change("main", 1, 7);
        c.op = Op::Read;
        c.origin = Origin::Backfill {
            backfill_id: "bf-1".into(),
            pipelines: None,
        };
        let e = encode(&t, &c, None, None).unwrap();
        assert_eq!(
            e.headers,
            vec![
                h(HEADER_IDEMPOTENCY_KEY, &hex(&c.idempotency_key())),
                h(HEADER_SCHEMA_VERSION, "1"),
                h(HEADER_OP, "read"),
                h(HEADER_ORIGIN, "backfill"),
                h(HEADER_BACKFILL_ID, "bf-1"),
                h(HEADER_SOURCE, "main"),
                h(HEADER_PAYLOAD_VERSION, "1"),
            ]
        );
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
    fn traceparent_header_when_given() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let c = change("main", 1, 7);
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let e = encode(&t, &c, Some(tp), None).unwrap();
        assert_eq!(e.headers.last().unwrap(), &h(HEADER_TRACEPARENT, tp));
        assert_eq!(e.headers.len(), 7);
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

    #[test]
    fn route_topic_overrides_template() {
        let t = TopicTemplate::parse("cdc.{table}").unwrap();
        let c = routed(&[("topic", RouteValue::Text("r6.a".into()))]);
        assert_eq!(encode(&t, &c, None, None).unwrap().topic, "r6.a");
        // A route without a topic uses the template.
        let c = routed(&[("headers", headers_map(&[("x", "1")]))]);
        assert_eq!(encode(&t, &c, None, None).unwrap().topic, "cdc.t");
    }

    #[test]
    fn route_illegal_topic_is_fatal() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let c = routed(&[("topic", RouteValue::Text("bad topic".into()))]);
        let msg = fatal_msg(encode(&t, &c, None, None).err().unwrap());
        assert!(msg.contains("bad topic"), "{msg}");
    }

    #[test]
    fn route_headers_appended() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let c = routed(&[("headers", headers_map(&[("x-a", "1"), ("x-b", "2")]))]);
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let e = encode(&t, &c, Some(tp), None).unwrap();
        let names: Vec<&str> = e.headers.iter().map(|(k, _)| k.as_ref()).collect();
        assert_eq!(&names[names.len() - 3..], ["traceparent", "x-a", "x-b"]);
        assert_eq!(e.headers.last().unwrap().1, b"2");
        assert_eq!(e.headers.len(), 9);
    }

    #[test]
    fn reserved_route_header_is_fatal() {
        let t = TopicTemplate::parse("cdc").unwrap();
        for name in ["walle-op", "Walle-Custom", "traceparent", "TraceParent"] {
            let c = routed(&[("headers", headers_map(&[(name, "x")]))]);
            let msg = fatal_msg(encode(&t, &c, None, None).err().unwrap());
            assert_eq!(msg, format!("header {name} is set by walle"));
        }
    }

    #[test]
    fn fenced_record_carries_pipeline_partition_epoch_and_offset() {
        use walle_core::payload::{HEADER_EPOCH, HEADER_PARTITION, HEADER_PIPELINE};
        let t = TopicTemplate::parse("cdc").unwrap();
        let c = change("main", 1, 7);
        let plain = encode(&t, &c, None, None).unwrap();
        let f = Fencing {
            replay: None,
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offset: Some(41),
        };
        let e = encode(&t, &c, None, Some(f)).unwrap();
        let mut expect = plain.headers.clone();
        expect.push(h(HEADER_PIPELINE, "hooks"));
        expect.push(h(HEADER_PARTITION, "3"));
        expect.push(h(HEADER_EPOCH, "9"));
        assert_eq!(e.headers, expect);
        let v: serde_json::Value = serde_json::from_slice(&e.value).unwrap();
        assert_eq!(
            v,
            serde_json::to_value(ChangeV1::with_offset(&c, Some(41))).unwrap()
        );
        assert_eq!(v["offset"], 41);
        // The unfenced record is today's bytes: no offset.
        let pv: serde_json::Value = serde_json::from_slice(&plain.value).unwrap();
        assert!(pv.get("offset").is_none());
        // A missing offset is omitted; the headers stay.
        let f = Fencing { offset: None, ..f };
        let e = encode(&t, &c, None, Some(f)).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&e.value).unwrap();
        assert!(v.get("offset").is_none());
        assert_eq!(e.headers.len(), plain.headers.len() + 3);
    }

    #[test]
    fn output_index_header_only_when_fanned() {
        use walle_core::payload::HEADER_OUTPUT_INDEX;
        let t = TopicTemplate::parse("cdc").unwrap();
        let mut c = change("main", 1, 7);
        let f = Fencing {
            replay: None,
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offset: Some(41),
        };
        c.output_index = 0;
        let plain = encode(&t, &c, None, Some(f)).unwrap();
        assert!(plain.headers.iter().all(|(k, _)| k != HEADER_OUTPUT_INDEX));
        assert_eq!(plain.headers.len(), 9);

        c.output_index = 3;
        let e = encode(&t, &c, None, Some(f)).unwrap();
        // The idempotency key covers the index; everything else is as unfanned, plus the header
        // after the fencing headers.
        let mut expect = plain.headers.clone();
        expect[0] = h(HEADER_IDEMPOTENCY_KEY, &hex(&c.idempotency_key()));
        expect.push(h(HEADER_OUTPUT_INDEX, "3"));
        assert_eq!(e.headers, expect);
        assert_eq!(HEADER_OUTPUT_INDEX, "walle-output-index");
        // Unfenced: after the walle headers.
        let e = encode(&t, &c, None, None).unwrap();
        assert_eq!(e.headers.last().unwrap(), &h(HEADER_OUTPUT_INDEX, "3"));
    }

    #[test]
    fn fencing_headers_precede_traceparent_and_route_headers() {
        let t = TopicTemplate::parse("cdc").unwrap();
        let c = routed(&[("headers", headers_map(&[("x-a", "1")]))]);
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let f = Fencing {
            replay: None,
            pipeline: "p",
            partition: 0,
            epoch: 1,
            offset: Some(0),
        };
        let e = encode(&t, &c, Some(tp), Some(f)).unwrap();
        let names: Vec<&str> = e.headers.iter().map(|(k, _)| k.as_ref()).collect();
        assert_eq!(
            &names[names.len() - 5..],
            [
                "walle-pipeline",
                "walle-partition",
                "walle-epoch",
                "traceparent",
                "x-a"
            ]
        );
    }

    #[test]
    fn fencing_headers_are_reserved_for_routes() {
        use walle_core::payload::{HEADER_EPOCH, HEADER_PARTITION, HEADER_PIPELINE};
        let t = TopicTemplate::parse("cdc").unwrap();
        for name in [
            HEADER_PIPELINE,
            HEADER_PARTITION,
            HEADER_EPOCH,
            "Walle-Pipeline",
            "Walle-Partition",
            "WALLE-EPOCH",
        ] {
            let c = routed(&[("headers", headers_map(&[(name, "1")]))]);
            let msg = fatal_msg(encode(&t, &c, None, None).err().unwrap());
            assert_eq!(msg, format!("header {name} is set by walle"));
        }
    }

    fn replayed(mut c: walle_core::Change) -> walle_core::Change {
        c.replay = Some(std::sync::Arc::new(walle_core::replay::ReplayMark {
            id: walle_core::replay::ReplayId("rp-7".into()),
            epoch: 5,
        }));
        c
    }

    #[test]
    fn route_headers_cannot_set_replay_names() {
        let t = TopicTemplate::parse("cdc").unwrap();
        for name in ["walle-replay-id", "Walle-Replay-Epoch", "WALLE-REPLAY-OF"] {
            let c = routed(&[("headers", headers_map(&[(name, "x")]))]);
            for c in [c.clone(), replayed(c)] {
                let err = encode(&t, &c, None, None).err().expect(name);
                assert_eq!(fatal_msg(err), format!("header {name} is set by walle"));
            }
        }
    }
}
