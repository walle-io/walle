//! Message attributes: the walle ones and the route's, within the services' limits.

use std::borrow::Cow;
use std::collections::BTreeMap;

use walle_core::payload::{
    HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_PAYLOAD_VERSION, HEADER_SOURCE, HEADER_TRACEPARENT,
    hex,
};
use walle_core::sink::{Fencing, SinkError, fencing_headers};
use walle_core::{Change, Op};

use crate::body::valid_xml_chars;

/// The most attributes one message carries (an SQS and SNS limit).
pub(crate) const MAX_ATTRIBUTES: usize = 10;

/// The data type of every attribute; AWS counts it in the message size.
const DATA_TYPE: &str = "String";

/// One `String` message attribute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Attr {
    pub name: Cow<'static, str>,
    pub value: String,
}

impl Attr {
    fn walle(name: &'static str, value: String) -> Self {
        Self {
            name: Cow::Borrowed(name),
            value,
        }
    }
}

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

/// The attributes walle sets, in this order: `walle-idempotency-key`, `walle-op`, `walle-source`,
/// `walle-payload-version`; under a fenced delivery `walle-pipeline`, `walle-partition`,
/// `walle-epoch`; and `traceparent` when the change is in a sampled trace.
///
/// A replayed change has `walle-replay-id` in `walle-epoch`'s place (alone when unfenced), so the
/// count is the same; its `walle-replay-epoch` and `walle-replay-of` are in the payload's
/// `replay` field only, to leave `route.attributes` its room.
pub(crate) fn walle_attributes(
    c: &Change,
    fencing: Option<Fencing<'_>>,
    traceparent: Option<&str>,
) -> Vec<Attr> {
    let mut attrs = vec![
        Attr::walle(HEADER_IDEMPOTENCY_KEY, hex(&c.idempotency_key())),
        Attr::walle(HEADER_OP, op_name(c.op).to_owned()),
        Attr::walle(HEADER_SOURCE, c.source_id.0.clone()),
        Attr::walle(HEADER_PAYLOAD_VERSION, "1".to_owned()),
    ];
    for (name, value) in fencing_headers(c, fencing) {
        attrs.push(Attr::walle(name, value));
    }
    if let Some(tp) = traceparent {
        attrs.push(Attr::walle(HEADER_TRACEPARENT, tp.to_owned()));
    }
    attrs
}

fn fatal(message: String) -> SinkError {
    SinkError::fatal(message)
}

/// A route attribute name: 1 to 256 characters of `[A-Za-z0-9_.-]`; not starting with `aws.`,
/// `amazon.` (any case), `walle-` or `.`; not ending with `.`; no `..`; not `traceparent`.
fn check_name(name: &str) -> Result<(), SinkError> {
    if name.is_empty() || name.len() > 256 {
        return Err(fatal(format!(
            "attribute name {name:?} must be 1 to 256 characters"
        )));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
    {
        return Err(fatal(format!(
            "attribute name {name:?} may only hold letters, digits, '_', '.' and '-'"
        )));
    }
    let lower = name.to_ascii_lowercase();
    if lower.starts_with("aws.")
        || lower.starts_with("amazon.")
        || lower.starts_with("walle-")
        || lower == HEADER_TRACEPARENT
    {
        return Err(fatal(format!(
            "attribute name {name:?} is reserved (aws., amazon., walle-, traceparent)"
        )));
    }
    if name.starts_with('.') || name.ends_with('.') || name.contains("..") {
        return Err(fatal(format!(
            "attribute name {name:?} must not start or end with '.' or hold '..'"
        )));
    }
    Ok(())
}

/// Append `route.attributes` to `attrs`. A bad name or value, or more than [`MAX_ATTRIBUTES`] in
/// all, is `Fatal`: the message can never be accepted.
pub(crate) fn add_route_attributes(
    attrs: &mut Vec<Attr>,
    route: Option<&BTreeMap<String, String>>,
) -> Result<(), SinkError> {
    let Some(route) = route else {
        return Ok(());
    };
    for (name, value) in route {
        check_name(name)?;
        if value.is_empty() {
            return Err(fatal(format!("attribute {name:?} has an empty value")));
        }
        if !valid_xml_chars(value) {
            return Err(fatal(format!(
                "attribute {name:?} has a character the service does not accept (outside the \
                 XML 1.0 character set)"
            )));
        }
        attrs.push(Attr {
            name: Cow::Owned(name.clone()),
            value: value.clone(),
        });
    }
    if attrs.len() > MAX_ATTRIBUTES {
        return Err(fatal(format!(
            "the message would carry {} attributes, over the limit of {MAX_ATTRIBUTES} (walle sets \
             {} of them)",
            attrs.len(),
            attrs.len() - route.len()
        )));
    }
    Ok(())
}

/// What the attributes add to the message size, as AWS counts it: each name, the type `String`
/// and each value.
pub(crate) fn attributes_bytes(attrs: &[Attr]) -> usize {
    attrs
        .iter()
        .map(|a| a.name.len() + DATA_TYPE.len() + a.value.len())
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::body::tests::change;

    fn fencing() -> Fencing<'static> {
        Fencing {
            replay: None,
            pipeline: "orders",
            partition: 3,
            epoch: 7,
            offset: Some(5),
        }
    }

    const TP: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    fn names(a: &[Attr]) -> Vec<&str> {
        a.iter().map(|a| a.name.as_ref()).collect()
    }

    fn route(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn walle_attributes_set() {
        let c = change("x");
        let plain = walle_attributes(&c, None, None);
        assert_eq!(
            names(&plain),
            [
                "walle-idempotency-key",
                "walle-op",
                "walle-source",
                "walle-payload-version"
            ]
        );
        assert_eq!(plain[0].value, hex(&c.idempotency_key()));
        assert_eq!(plain[0].value.len(), 32);
        assert_eq!(plain[1].value, "insert");
        assert_eq!(plain[2].value, "main");
        assert_eq!(plain[3].value, "1");

        let fenced = walle_attributes(&c, Some(fencing()), None);
        assert_eq!(fenced.len(), 7);
        assert_eq!(
            names(&fenced)[4..],
            ["walle-pipeline", "walle-partition", "walle-epoch"]
        );
        assert_eq!(
            fenced[4..]
                .iter()
                .map(|a| a.value.as_str())
                .collect::<Vec<_>>(),
            ["orders", "3", "7"]
        );

        let traced = walle_attributes(&c, Some(fencing()), Some(TP));
        assert_eq!(traced.len(), 8);
        assert_eq!(traced[7].name, "traceparent");
        assert_eq!(traced[7].value, TP);
        assert_eq!(walle_attributes(&c, None, Some(TP)).len(), 5);
    }

    #[test]
    fn attribute_cap_is_fatal_alone() {
        let c = change("x");
        let mut attrs = walle_attributes(&c, Some(fencing()), Some(TP));
        let err = add_route_attributes(
            &mut attrs,
            Some(&route(&[("a", "1"), ("b", "2"), ("c", "3")])),
        )
        .unwrap_err();
        assert_eq!(err.class, walle_core::sink::ErrorClass::Fatal);
        assert!(err.message.contains("limit of 10"), "{}", err.message);
        // Two route attributes still fit (8 + 2 = 10).
        let mut attrs = walle_attributes(&c, Some(fencing()), Some(TP));
        add_route_attributes(&mut attrs, Some(&route(&[("a", "1"), ("b", "2")]))).unwrap();
        assert_eq!(attrs.len(), MAX_ATTRIBUTES);
    }

    #[test]
    fn route_attribute_name_rules() {
        let try_one = |name: &str, value: &str| {
            let mut attrs = Vec::new();
            add_route_attributes(&mut attrs, Some(&route(&[(name, value)])))
        };
        for bad in [
            "aws.x",
            "AWS.x",
            "Amazon.y",
            "walle-x",
            "Walle-x",
            ".x",
            "x.",
            "a..b",
            "traceparent",
            "Traceparent",
            "",
            "a b",
            "é",
            &"a".repeat(257),
        ] {
            assert!(try_one(bad, "v").is_err(), "{bad:?} should be rejected");
        }
        for good in ["team_id", "a.b-c", "awsx", "walle_x", &"a".repeat(256)] {
            assert!(try_one(good, "v").is_ok(), "{good:?} should be accepted");
        }
        assert!(try_one("ok", "").is_err());
        assert!(try_one("ok", "a\u{1}b").is_err());
        assert!(try_one("ok", "a\u{FFFF}").is_err());
        assert!(try_one("ok", "tab\tnl\n").is_ok());
        add_route_attributes(&mut Vec::new(), None).unwrap();
    }

    #[test]
    fn attribute_bytes_count_name_type_and_value() {
        let attrs = vec![
            Attr {
                name: "ab".into(),
                value: "cde".into(),
            },
            Attr {
                name: "f".into(),
                value: "g".into(),
            },
        ];
        assert_eq!(attributes_bytes(&attrs), (2 + 6 + 3) + (1 + 6 + 1));
    }

    #[test]
    fn route_attributes_cannot_set_replay_names() {
        for name in ["walle-replay-id", "Walle-Replay-Epoch", "WALLE-REPLAY-OF"] {
            let mut attrs = Vec::new();
            let e = add_route_attributes(&mut attrs, Some(&route(&[(name, "x")]))).unwrap_err();
            assert!(e.message.contains("is reserved"), "{}", e.message);
        }
    }
}
