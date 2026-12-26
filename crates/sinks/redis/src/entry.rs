//! A change as a stream entry: one `XADD` of `payload` (the payload v1 JSON, as the Kafka value)
//! and the Kafka header set as further fields.

use std::borrow::Cow;

use bytes::Bytes;
use walle_core::payload::{
    ChangeV1, HEADER_BACKFILL_ID, HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_ORIGIN,
    HEADER_OUTPUT_INDEX, HEADER_PAYLOAD_VERSION, HEADER_SCHEMA_VERSION, HEADER_SOURCE,
    HEADER_TRACEPARENT, hex,
};
use walle_core::sink::{Fencing, SinkError, delivery_headers};
use walle_core::template::NameTemplate;
use walle_core::{Change, Op, Origin};

/// The field holding the payload.
const PAYLOAD_FIELD: &str = "payload";
/// Redis keys are at most 512 MB; walle allows 1 KiB, which keeps errors and logs readable.
const MAX_STREAM_KEY: usize = 1024;

/// One change as a stream entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    pub stream: String,
    pub fields: Vec<(Cow<'static, str>, Bytes)>,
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

fn text(name: &'static str, value: impl Into<Bytes>) -> (Cow<'static, str>, Bytes) {
    (Cow::Borrowed(name), value.into())
}

/// Map `c` to an entry: the stream from `route.stream` or `template`, then the fields `payload`,
/// the Kafka header set, the fencing fields (and the payload's `offset`) when `fencing` is given,
/// `walle-output-index` when above 0, `traceparent` when given, and the route's `fields`. Without `fencing` the entry has no
/// fencing fields and no `offset`. A replayed change has `walle-replay-id` in place of
/// `walle-epoch` (also without `fencing`), then `walle-replay-epoch` and `walle-replay-of`.
///
/// `Fatal` (for this change only): a stream key that is empty or over 1024 bytes, a route field
/// with an empty or reserved name (`payload`, `walle-*`, `traceparent`, case-insensitive).
pub(crate) fn encode(
    template: &NameTemplate,
    c: &Change,
    fencing: Option<Fencing<'_>>,
    traceparent: Option<&str>,
) -> Result<Entry, SinkError> {
    let route = c.route.as_deref();
    let stream = match route.and_then(|r| r.text("stream")) {
        Some(s) => s.to_owned(),
        None => template.render(c).into_owned(),
    };
    if stream.is_empty() || stream.len() > MAX_STREAM_KEY {
        return Err(SinkError::fatal(format!(
            "stream key is {} bytes, expected 1 to {MAX_STREAM_KEY}",
            stream.len()
        )));
    }
    let payload = serde_json::to_vec(&ChangeV1::with_offset(c, fencing.and_then(|f| f.offset)))
        .map_err(|e| SinkError::fatal(format!("cannot encode change as payload v1: {e}")))?;

    let mut fields = vec![
        text(PAYLOAD_FIELD, payload),
        text(
            HEADER_IDEMPOTENCY_KEY,
            hex(&c.idempotency_key()).into_bytes(),
        ),
        text(
            HEADER_SCHEMA_VERSION,
            c.schema_version.to_string().into_bytes(),
        ),
        text(HEADER_OP, op_name(c.op).as_bytes()),
    ];
    match &c.origin {
        Origin::Stream => fields.push(text(HEADER_ORIGIN, &b"stream"[..])),
        Origin::Backfill { backfill_id, .. } => {
            fields.push(text(HEADER_ORIGIN, &b"backfill"[..]));
            fields.push(text(HEADER_BACKFILL_ID, backfill_id.clone().into_bytes()));
        }
    }
    fields.push(text(HEADER_SOURCE, c.source_id.0.clone().into_bytes()));
    fields.push(text(HEADER_PAYLOAD_VERSION, &b"1"[..]));
    for (name, value) in delivery_headers(c, fencing) {
        fields.push(text(name, value.into_bytes()));
    }
    if c.output_index > 0 {
        fields.push(text(
            HEADER_OUTPUT_INDEX,
            c.output_index.to_string().into_bytes(),
        ));
    }
    if let Some(tp) = traceparent {
        fields.push(text(HEADER_TRACEPARENT, tp.as_bytes().to_vec()));
    }
    if let Some(extra) = route.and_then(|r| r.map("fields")) {
        for (name, value) in extra {
            let lower = name.to_ascii_lowercase();
            if name.is_empty() {
                return Err(SinkError::fatal("route field name is empty"));
            }
            if lower == PAYLOAD_FIELD || lower.starts_with("walle-") || lower == HEADER_TRACEPARENT
            {
                return Err(SinkError::fatal(format!(
                    "route field {name:?} is reserved by walle"
                )));
            }
            fields.push((
                Cow::Owned(name.clone()),
                Bytes::from(value.clone().into_bytes()),
            ));
        }
    }
    Ok(Entry { stream, fields })
}

/// `XADD stream [MAXLEN ~ max_len] * field value ...`.
pub(crate) fn xadd_cmd(e: &Entry, max_len: Option<u64>) -> redis::Cmd {
    let mut cmd = redis::cmd("XADD");
    cmd.arg(e.stream.as_str());
    if let Some(n) = max_len {
        cmd.arg("MAXLEN").arg("~").arg(n);
    }
    cmd.arg("*");
    for (name, value) in &e.fields {
        cmd.arg(name.as_ref()).arg(&value[..]);
    }
    cmd
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::borrow::Cow;
    use std::sync::Arc;
    use walle_core::payload::{
        HEADER_BACKFILL_ID, HEADER_EPOCH, HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_ORIGIN,
        HEADER_PARTITION, HEADER_PAYLOAD_VERSION, HEADER_PIPELINE, HEADER_SCHEMA_VERSION,
        HEADER_SOURCE, HEADER_TRACEPARENT, hex,
    };
    use walle_core::sink::ErrorClass;
    use walle_core::{Change, Op, Origin, Route, RouteValue};
    use walle_testkit::change;

    fn tpl(s: &str) -> NameTemplate {
        NameTemplate::parse(s).unwrap()
    }

    fn f(name: &'static str, v: &str) -> (Cow<'static, str>, Bytes) {
        (Cow::Borrowed(name), Bytes::copy_from_slice(v.as_bytes()))
    }

    fn names(e: &Entry) -> Vec<&str> {
        e.fields.iter().map(|(n, _)| n.as_ref()).collect()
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

    fn fields_route(pairs: &[(&str, &str)]) -> RouteValue {
        RouteValue::Map(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        )
    }

    fn fatal(r: Result<Entry, SinkError>) -> String {
        let e = r.unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        e.message
    }

    #[test]
    fn payload_field_is_payload_v1() {
        let mut c = change("main", 1, 7);
        c.op = Op::Update;
        let e = encode(&tpl("walle"), &c, None, None).unwrap();
        assert_eq!(e.stream, "walle");
        assert_eq!(e.fields[0].0, "payload");
        assert_eq!(
            e.fields[0].1[..],
            serde_json::to_vec(&ChangeV1::new(&c)).unwrap()[..]
        );
        // Fenced: the offset is in the payload.
        let fencing = Fencing {
            replay: None,
            pipeline: "p",
            partition: 1,
            epoch: 2,
            offset: Some(41),
        };
        let e = encode(&tpl("walle"), &c, Some(fencing), None).unwrap();
        let want = serde_json::to_vec(&ChangeV1::with_offset(&c, Some(41))).unwrap();
        assert_eq!(e.fields[0].1[..], want[..]);
        assert!(String::from_utf8_lossy(&e.fields[0].1).contains("\"offset\":41"));
    }

    #[test]
    fn fields_match_kafka_headers() {
        let mut c = change("main", 1, 7);
        c.op = Op::Update;
        c.schema_version = 3;
        let e = encode(&tpl("walle"), &c, None, None).unwrap();
        assert_eq!(
            e.fields[1..],
            [
                f(HEADER_IDEMPOTENCY_KEY, &hex(&c.idempotency_key())),
                f(HEADER_SCHEMA_VERSION, "3"),
                f(HEADER_OP, "update"),
                f(HEADER_ORIGIN, "stream"),
                f(HEADER_SOURCE, "main"),
                f(HEADER_PAYLOAD_VERSION, "1"),
            ]
        );

        let mut c = change("main", 1, 7);
        c.op = Op::Read;
        c.origin = Origin::Backfill {
            backfill_id: "bf-1".into(),
            pipelines: None,
        };
        let e = encode(&tpl("walle"), &c, None, None).unwrap();
        assert_eq!(
            e.fields[1..],
            [
                f(HEADER_IDEMPOTENCY_KEY, &hex(&c.idempotency_key())),
                f(HEADER_SCHEMA_VERSION, "1"),
                f(HEADER_OP, "read"),
                f(HEADER_ORIGIN, "backfill"),
                f(HEADER_BACKFILL_ID, "bf-1"),
                f(HEADER_SOURCE, "main"),
                f(HEADER_PAYLOAD_VERSION, "1"),
            ]
        );

        // A fanned-out output (index above 0) adds `walle-output-index` after the fencing fields,
        // as Kafka does; an unfanned one adds nothing.
        let mut c = change("main", 1, 7);
        let fencing = Fencing {
            replay: None,
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offset: Some(5),
        };
        let plain = encode(&tpl("walle"), &c, Some(fencing), None).unwrap();
        assert!(plain.fields.iter().all(|(k, _)| k != HEADER_OUTPUT_INDEX));
        c.output_index = 3;
        let e = encode(&tpl("walle"), &c, Some(fencing), None).unwrap();
        let mut expect = plain.fields.clone();
        expect[1] = f(HEADER_IDEMPOTENCY_KEY, &hex(&c.idempotency_key()));
        expect.push(f(HEADER_OUTPUT_INDEX, "3"));
        assert_eq!(e.fields[1..], expect[1..]);
        assert_eq!(HEADER_OUTPUT_INDEX, "walle-output-index");

        // Fenced, then traceparent, then route fields.
        let c = routed(&[("fields", fields_route(&[("tenant", "acme")]))]);
        let fencing = Fencing {
            replay: None,
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offset: Some(5),
        };
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let e = encode(&tpl("walle"), &c, Some(fencing), Some(tp)).unwrap();
        assert_eq!(
            names(&e),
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
                HEADER_TRACEPARENT,
                "tenant",
            ]
        );
        assert_eq!(e.fields[7], f(HEADER_PIPELINE, "hooks"));
        assert_eq!(e.fields[8], f(HEADER_PARTITION, "3"));
        assert_eq!(e.fields[9], f(HEADER_EPOCH, "9"));
        assert_eq!(e.fields[10], f(HEADER_TRACEPARENT, tp));
        assert_eq!(
            e.fields[11],
            (Cow::Owned("tenant".to_owned()), Bytes::from_static(b"acme"))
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
    fn reserved_field_names_fatal() {
        for name in [
            "payload",
            "PAYLOAD",
            "Walle-x",
            "walle-",
            "traceparent",
            "TraceParent",
            "",
        ] {
            let c = routed(&[("fields", fields_route(&[(name, "v")]))]);
            let m = fatal(encode(&tpl("walle"), &c, None, None));
            assert!(m.contains("field"), "{name}: {m}");
        }
        // Names that merely look similar are fine.
        let c = routed(&[(
            "fields",
            fields_route(&[("walle", "1"), ("payloads", "2"), ("x-walle-y", "3")]),
        )]);
        encode(&tpl("walle"), &c, None, None).unwrap();
    }

    #[test]
    fn route_stream_overrides_template() {
        let c = routed(&[("stream", RouteValue::Text("custom:s".into()))]);
        let e = encode(&tpl("walle:{table}"), &c, None, None).unwrap();
        assert_eq!(e.stream, "custom:s");
        // No route stream: the template, with the change's identity.
        let c = change("main", 1, 7);
        let e = encode(&tpl("w:{source}:{schema}:{table}:{key}"), &c, None, None).unwrap();
        assert_eq!(
            e.stream,
            format!(
                "w:main:{}:{}:{}",
                c.namespace,
                c.table,
                walle_core::group_key::key_token(&c)
            )
        );
    }

    #[test]
    fn stream_key_length_bounds() {
        let c = change("main", 1, 7);
        let max = "k".repeat(1024);
        assert_eq!(
            encode(&tpl(&max), &c, None, None).unwrap().stream.len(),
            1024
        );
        let m = fatal(encode(&tpl(&"k".repeat(1025)), &c, None, None));
        assert!(m.contains("1024"), "{m}");
        // A rendered empty key, from the template or the route.
        let m = fatal(encode(&tpl(""), &c, None, None));
        assert!(m.contains("1024"), "{m}");
        let c = routed(&[("stream", RouteValue::Text(String::new()))]);
        assert!(fatal(encode(&tpl("walle"), &c, None, None)).contains("1024"));
        let c = routed(&[("stream", RouteValue::Text("x".repeat(1025)))]);
        assert!(fatal(encode(&tpl("walle"), &c, None, None)).contains("1024"));
    }

    fn packed(e: &Entry, max_len: Option<u64>) -> String {
        String::from_utf8(xadd_cmd(e, max_len).get_packed_command()).unwrap()
    }

    fn resp(args: &[&str]) -> String {
        let mut s = format!("*{}\r\n", args.len());
        for a in args {
            s.push_str(&format!("${}\r\n{a}\r\n", a.len()));
        }
        s
    }

    #[test]
    fn xadd_cmd_shape() {
        let e = Entry {
            stream: "k".into(),
            fields: vec![f("payload", "{}"), f("walle-op", "insert")],
        };
        assert_eq!(
            packed(&e, Some(100)),
            resp(&[
                "XADD", "k", "MAXLEN", "~", "100", "*", "payload", "{}", "walle-op", "insert"
            ])
        );
        assert_eq!(
            packed(&e, None),
            resp(&["XADD", "k", "*", "payload", "{}", "walle-op", "insert"])
        );
        assert!(!packed(&e, None).contains("MAXLEN"));
    }

    fn replayed(mut c: walle_core::Change) -> walle_core::Change {
        c.replay = Some(std::sync::Arc::new(walle_core::replay::ReplayMark {
            id: walle_core::replay::ReplayId("rp-7".into()),
            epoch: 5,
        }));
        c
    }

    #[test]
    fn replay_headers_never_carry_walle_epoch() {
        let live = change("main", 1, 7);
        let mut c = replayed(live.clone());
        let of = hex(&live.idempotency_key());
        let mark = c.replay.clone();
        let fencing = Fencing {
            replay: mark.as_deref(),
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offset: Some(41),
        };
        let expected = |c: &Change, of: &str, fencing: &[(&'static str, &str)]| {
            let mut list = vec![
                f(HEADER_IDEMPOTENCY_KEY, &hex(&c.idempotency_key())),
                f(HEADER_SCHEMA_VERSION, "1"),
                f(HEADER_OP, "insert"),
                f(HEADER_ORIGIN, "stream"),
                f(HEADER_SOURCE, "main"),
                f(HEADER_PAYLOAD_VERSION, "1"),
            ];
            list.extend(fencing.iter().map(|(k, v)| f(k, v)));
            list.push(f("walle-replay-epoch", "5"));
            list.push(f("walle-replay-of", of));
            list
        };
        let fenced = [
            ("walle-pipeline", "hooks"),
            ("walle-partition", "3"),
            ("walle-replay-id", "rp-7"),
        ];
        let e = encode(&tpl("walle"), &c, Some(fencing), None).unwrap();
        assert_eq!(e.fields[1..], expected(&c, &of, &fenced));
        let e = encode(&tpl("walle"), &c, None, None).unwrap();
        assert_eq!(
            e.fields[1..],
            expected(&c, &of, &[("walle-replay-id", "rp-7")])
        );

        // A fanned-out output has its own key and says which one it is; `walle-replay-of` is
        // the key that output has live.
        let mut live_fanned = live.clone();
        live_fanned.output_index = 2;
        let of = hex(&live_fanned.idempotency_key());
        let key = c.idempotency_key();
        c.output_index = 2;
        assert_ne!(c.idempotency_key(), key);
        let e = encode(&tpl("walle"), &c, Some(fencing), None).unwrap();
        let mut want = expected(&c, &of, &fenced);
        want.push(f(HEADER_OUTPUT_INDEX, "2"));
        assert_eq!(e.fields[1..], want);
    }

    #[test]
    fn route_fields_cannot_set_replay_names() {
        for name in ["walle-replay-id", "Walle-Replay-Epoch", "WALLE-REPLAY-OF"] {
            let c = replayed(routed(&[("fields", fields_route(&[(name, "x")]))]));
            assert_eq!(
                fatal(encode(&tpl("walle"), &c, None, None)),
                format!("route field {name:?} is reserved by walle")
            );
        }
    }
}
