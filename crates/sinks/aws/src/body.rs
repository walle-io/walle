//! The message body: payload v1 JSON of the change.

use walle_core::Change;
use walle_core::payload::ChangeV1;
use walle_core::sink::SinkError;

/// Whether every character of `s` is allowed in an SQS or SNS message (the XML 1.0 set: tab, LF,
/// CR, U+0020 to U+D7FF, U+E000 to U+FFFD, and above U+FFFF).
pub(crate) fn valid_xml_chars(s: &str) -> bool {
    s.chars().all(|c| {
        matches!(c, '\t' | '\n' | '\r' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..)
    })
}

/// Whether `s` is a `MessageGroupId`: 1 to 128 characters of `[A-Za-z0-9]` and ASCII punctuation.
pub(crate) fn valid_group_id(s: &str) -> bool {
    (1..=128).contains(&s.len()) && s.chars().all(|c| c.is_ascii_graphic())
}

/// The payload v1 JSON of `c`, with its `offset` under a fenced delivery. It is the Kafka value
/// except that U+FFFE and U+FFFF inside strings (the only characters of the set the services
/// refuse that serde_json writes raw) are written as `\ufffe` and `\uffff`, which parses back to
/// the same string. A body that still holds a character outside the XML set is `Fatal`.
pub(crate) fn json_body(c: &Change, offset: Option<u64>) -> Result<String, SinkError> {
    let mut body = serde_json::to_string(&ChangeV1::with_offset(c, offset))
        .map_err(|e| SinkError::fatal(format!("cannot encode change as payload v1: {e}")))?;
    if body.contains(['\u{FFFE}', '\u{FFFF}']) {
        body = body
            .replace('\u{FFFE}', "\\ufffe")
            .replace('\u{FFFF}', "\\uffff");
    }
    if !valid_xml_chars(&body) {
        return Err(SinkError::fatal(
            "the message body has a character the service does not accept (outside the XML 1.0 \
             character set)",
        ));
    }
    Ok(body)
}

#[cfg(test)]
pub(crate) mod tests {
    use walle_core::{Change, Op, Origin, Position, Row, SourceId, Txn, Value};

    use super::*;

    pub(crate) fn change(text: &str) -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from("main"),
            namespace: "public".into(),
            table: "users".into(),
            op: Op::Insert,
            key: Row(vec![Value::Int(1)]),
            before: None,
            after: Some(Row(vec![Value::Int(1), Value::Text(text.into())])),
            changed_cols: None,
            schema_version: 1,
            position: Position::postgres(1, 0),
            txn: Some(Txn {
                id: 9,
                commit_ts: 1_700_000_000_000_000,
                seq: 0,
                last: true,
            }),
            origin: Origin::Stream,
            route: None,
            message: None,
            schema: None,
            trace: None,
        }
    }

    #[test]
    fn body_escapes_noncharacters() {
        let c = change("a\u{FFFF}b\u{FFFE}");
        let body = json_body(&c, None).unwrap();
        assert!(body.contains("\\uffff"), "{body}");
        assert!(body.contains("\\ufffe"), "{body}");
        assert!(!body.contains(['\u{FFFE}', '\u{FFFF}']));
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            parsed["after"]["2"]["v"].as_str(),
            Some("a\u{FFFF}b\u{FFFE}")
        );
        assert!(valid_xml_chars(&body));
    }

    #[test]
    fn body_is_the_kafka_value_without_such_characters() {
        let c = change("plain \u{1F600} text\n");
        for offset in [None, Some(42)] {
            assert_eq!(
                json_body(&c, offset).unwrap().into_bytes(),
                serde_json::to_vec(&walle_core::payload::ChangeV1::with_offset(&c, offset))
                    .unwrap()
            );
        }
        assert!(json_body(&c, Some(42)).unwrap().contains("\"offset\":42"));
    }

    #[test]
    fn xml_character_set() {
        assert!(valid_xml_chars(
            "a\tb\nc\rd \u{D7FF}\u{E000}\u{FFFD}\u{10000}"
        ));
        for bad in ["\u{0}", "\u{1}", "\u{B}", "\u{FFFE}", "\u{FFFF}"] {
            assert!(!valid_xml_chars(bad), "{bad:?}");
        }
    }

    #[test]
    fn group_id_rules() {
        assert!(valid_group_id("a"));
        assert!(valid_group_id(&"a".repeat(128)));
        assert!(valid_group_id("Az09!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~"));
        assert!(!valid_group_id(""));
        assert!(!valid_group_id(&"a".repeat(129)));
        assert!(!valid_group_id("a b"));
        assert!(!valid_group_id("é"));
        assert!(!valid_group_id("a\n"));
    }
}
