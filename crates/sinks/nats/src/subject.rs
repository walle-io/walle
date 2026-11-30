//! Subjects: the subject template, the `{key}` token and the NATS subject rules. Pure functions:
//! no connection, no server.

use std::borrow::Cow;

use data_encoding::BASE32_NOPAD;
use walle_core::Change;
use walle_core::sink::SinkError;

/// The longest subject walle publishes to, in bytes.
pub const MAX_SUBJECT_BYTES: usize = 1024;

/// The `{key}` token of `c`: the first 16 bytes of `blake3(group_key)` as 26 lowercase base32
/// characters (RFC 4648 alphabet, no padding). Fixed length and subject-safe; equal group keys
/// give equal tokens.
pub fn key_token(c: &Change) -> String {
    let digest = blake3::hash(&c.group_key());
    let mut token = BASE32_NOPAD.encode(&digest.as_bytes()[..16]);
    token.make_ascii_lowercase();
    token
}

/// Whether `s` can be one subject token: non-empty, with no `.`, `*`, `>`, whitespace or control
/// character.
pub fn valid_token(s: &str) -> bool {
    !s.is_empty()
        && !s
            .chars()
            .any(|c| matches!(c, '.' | '*' | '>') || c.is_whitespace() || c.is_control())
}

/// Check a subject to publish to: non-empty tokens, no whitespace, control characters, `*` or
/// `>`, not starting with `$` (reserved for the server), at most [`MAX_SUBJECT_BYTES`] bytes.
/// `Err` holds the reason.
pub fn valid_subject(s: &str) -> Result<(), String> {
    if s.is_empty() {
        return Err("it is empty".into());
    }
    if s.len() > MAX_SUBJECT_BYTES {
        return Err(format!(
            "it is {} bytes, over the limit of {MAX_SUBJECT_BYTES}",
            s.len()
        ));
    }
    if s.starts_with('$') {
        return Err("it starts with '$', which is reserved for the server".into());
    }
    if let Some(c) = s
        .chars()
        .find(|c| c.is_whitespace() || c.is_control() || matches!(c, '*' | '>'))
    {
        return Err(format!("it contains {c:?}"));
    }
    if s.split('.').any(str::is_empty) {
        return Err("it has an empty token".into());
    }
    Ok(())
}

/// NATS wildcard match of `subject` against `filter`: `*` matches one token, a trailing `>`
/// matches one or more tokens.
pub fn subject_matches(filter: &str, subject: &str) -> bool {
    let mut f = filter.split('.');
    let mut s = subject.split('.');
    loop {
        match (f.next(), s.next()) {
            (Some(">"), Some(_)) => return f.next().is_none(),
            (Some("*"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Lit(String),
    Source,
    Namespace,
    Table,
    Key,
}

impl Part {
    fn is_placeholder(&self) -> bool {
        !matches!(self, Part::Lit(_))
    }
}

/// A subject template: literal text with the placeholders `{source}`, `{namespace}`, `{schema}`
/// (an alias of `{namespace}`), `{table}` and `{key}` ([`key_token`]). `{{` and `}}` produce
/// literal braces. A placeholder fills a whole token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubjectTemplate {
    parts: Vec<Part>,
    /// The subject when the template has no placeholders (validated at parse).
    static_subject: Option<String>,
}

fn fatal(message: impl Into<String>) -> SinkError {
    SinkError::fatal(message)
}

impl SubjectTemplate {
    /// Parse a template. An unknown placeholder, an unbalanced brace, a placeholder that does not
    /// fill a whole token, or an illegal static subject is `Fatal`.
    pub fn parse(s: &str) -> Result<SubjectTemplate, SinkError> {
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
                        "nats subject template {s:?}: unbalanced '}}' (write '}}}}' for a literal brace)"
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
                            "nats subject template {s:?}: unbalanced '{{' (write '{{{{' for a literal brace)"
                        )));
                    }
                    let part = match name.as_str() {
                        "source" => Part::Source,
                        "namespace" | "schema" => Part::Namespace,
                        "table" => Part::Table,
                        "key" => Part::Key,
                        _ => {
                            return Err(fatal(format!(
                                "nats subject template {s:?}: unknown placeholder {{{name}}} \
                                 (use {{source}}, {{namespace}}, {{schema}}, {{table}} or {{key}})"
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
        check_whole_tokens(s, &parts)?;
        // The template with each placeholder as a fixed valid token: the literal parts must make a
        // valid subject, or every change would fail at render.
        let probe: String = parts
            .iter()
            .map(|p| match p {
                Part::Lit(l) => l.as_str(),
                _ => "x",
            })
            .collect();
        if let Err(reason) = valid_subject(&probe) {
            return Err(fatal(format!(
                "nats subject template {s:?} cannot make a valid subject: {reason}"
            )));
        }
        let static_subject = if parts.iter().any(Part::is_placeholder) {
            None
        } else {
            Some(probe)
        };
        Ok(SubjectTemplate {
            parts,
            static_subject,
        })
    }

    /// The subject for `c`: borrowed for a static subject. A rendered subject that breaks the
    /// subject rules, or a `{source}`, `{namespace}` or `{table}` value that cannot be one token,
    /// is `Fatal`.
    pub fn render(&self, c: &Change) -> Result<Cow<'_, str>, SinkError> {
        if let Some(subject) = &self.static_subject {
            return Ok(Cow::Borrowed(subject));
        }
        let mut out = String::new();
        let mut bad_value: Option<(&str, &str)> = None;
        for part in &self.parts {
            let (what, value) = match part {
                Part::Lit(l) => {
                    out.push_str(l);
                    continue;
                }
                Part::Key => {
                    out.push_str(&key_token(c));
                    continue;
                }
                Part::Source => ("source", c.source_id.0.as_str()),
                Part::Namespace => ("namespace", c.namespace.as_str()),
                Part::Table => ("table", c.table.as_str()),
            };
            if bad_value.is_none() && !valid_token(value) {
                bad_value = Some((what, value));
            }
            out.push_str(value);
        }
        if let Some((what, value)) = bad_value {
            return Err(fatal(format!(
                "nats subject {out:?}: the {what} value {value:?} cannot be a subject token \
                 (it is empty or contains '.', '*', '>', whitespace or a control character)"
            )));
        }
        if let Err(reason) = valid_subject(&out) {
            return Err(illegal_subject(&out, &reason));
        }
        Ok(Cow::Owned(out))
    }

    /// The template as a subject filter: each placeholder as `*`.
    pub fn pattern(&self) -> String {
        self.parts
            .iter()
            .map(|p| match p {
                Part::Lit(l) => l.as_str(),
                _ => "*",
            })
            .collect()
    }
}

/// Every placeholder must be a whole token: bounded by a `.` (or an end) on both sides, so
/// `{{wildcard(i)}}` and `{{partition(N, i)}}` can address it.
fn check_whole_tokens(template: &str, parts: &[Part]) -> Result<(), SinkError> {
    for (i, part) in parts.iter().enumerate() {
        if !part.is_placeholder() {
            continue;
        }
        let before_ok = match i.checked_sub(1).map(|j| &parts[j]) {
            None => true,
            Some(Part::Lit(l)) => l.ends_with('.'),
            Some(_) => false,
        };
        let after_ok = match parts.get(i + 1) {
            None => true,
            Some(Part::Lit(l)) => l.starts_with('.'),
            Some(_) => false,
        };
        if !before_ok || !after_ok {
            return Err(fatal(format!(
                "nats subject template {template:?}: a placeholder must fill a whole token \
                 (write cdc.{{table}}, not cdc.t_{{table}})"
            )));
        }
    }
    Ok(())
}

fn illegal_subject(subject: &str, reason: &str) -> SinkError {
    fatal(format!("nats subject {subject:?} is not valid: {reason}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use walle_core::sink::ErrorClass;
    use walle_testkit::change;

    fn fatal_msg(e: SinkError) -> String {
        assert_eq!(e.class, ErrorClass::Fatal);
        e.message
    }

    #[test]
    fn key_token_golden() {
        let token = key_token(&change("main", 1, 7));
        assert_eq!(token, "7yagnwrz22leygm6wpnd23rmiq"); // gitleaks:allow
        assert_eq!(token.len(), 26);
        assert!(
            token
                .bytes()
                .all(|b| matches!(b, b'a'..=b'z' | b'2'..=b'7'))
        );
    }

    #[test]
    fn key_token_equal_for_equal_keys_distinct_otherwise() {
        assert_eq!(
            key_token(&change("main", 1, 7)),
            key_token(&change("main", 99, 7))
        );
        assert_ne!(
            key_token(&change("main", 1, 7)),
            key_token(&change("main", 1, 8))
        );
    }

    #[test]
    fn template_renders_placeholders() {
        let t = SubjectTemplate::parse("cdc.{source}.{schema}.{table}.{key}").unwrap();
        let mut c = change("main", 1, 7);
        c.table = "users".into();
        assert_eq!(
            t.render(&c).unwrap(),
            format!("cdc.main.public.users.{}", key_token(&c))
        );
        let ns = SubjectTemplate::parse("{namespace}").unwrap();
        let schema = SubjectTemplate::parse("{schema}").unwrap();
        assert_eq!(ns.render(&c).unwrap(), "public");
        assert_eq!(schema.render(&c).unwrap(), ns.render(&c).unwrap());
    }

    #[test]
    fn placeholder_must_be_whole_token() {
        for bad in [
            "cdc.t_{table}",
            "{table}x",
            "{source}{table}",
            "a.{table}{key}",
        ] {
            let msg = fatal_msg(SubjectTemplate::parse(bad).unwrap_err());
            assert!(msg.contains("whole token"), "{bad}: {msg}");
        }
        assert!(SubjectTemplate::parse("cdc.{table}").is_ok());
        assert!(SubjectTemplate::parse("{{x}}.{table}").is_ok());
    }

    #[test]
    fn unknown_placeholder_and_unbalanced_braces_rejected() {
        let msg = fatal_msg(SubjectTemplate::parse("cdc.{bogus}").unwrap_err());
        assert!(msg.contains("{bogus}"), "{msg}");
        let msg = fatal_msg(SubjectTemplate::parse("cdc.{table").unwrap_err());
        assert!(msg.contains("unbalanced"), "{msg}");
        let msg = fatal_msg(SubjectTemplate::parse("cdc}").unwrap_err());
        assert!(msg.contains("unbalanced"), "{msg}");
        // A static subject that breaks the rules.
        fatal_msg(SubjectTemplate::parse("a..b").unwrap_err());
        fatal_msg(SubjectTemplate::parse("$JS.x").unwrap_err());
    }

    #[test]
    fn literal_parts_of_a_placeholder_template_are_validated_at_parse() {
        for bad in [
            "cdc.>.{table}",
            "cdc..{table}",
            "{table}.",
            "$JS.{table}",
            "c d.{table}",
        ] {
            let msg = fatal_msg(SubjectTemplate::parse(bad).unwrap_err());
            assert!(msg.contains(&format!("{bad:?}")), "{bad}: {msg}");
        }
        for ok in [
            "cdc.{table}",
            "{source}.{namespace}.{table}.{key}",
            "{{x}}.{table}",
            "a.b.{key}",
        ] {
            assert!(SubjectTemplate::parse(ok).is_ok(), "{ok}");
        }
    }

    #[test]
    fn static_subject_borrows() {
        let t = SubjectTemplate::parse("cdc.all").unwrap();
        let c = change("main", 1, 1);
        assert!(matches!(t.render(&c).unwrap(), Cow::Borrowed("cdc.all")));
    }

    #[test]
    fn pattern_replaces_placeholders() {
        let t = SubjectTemplate::parse("cdc.{source}.{schema}.{table}.{key}").unwrap();
        assert_eq!(t.pattern(), "cdc.*.*.*.*");
        assert_eq!(
            SubjectTemplate::parse("cdc.all").unwrap().pattern(),
            "cdc.all"
        );
    }

    #[test]
    fn illegal_value_is_fatal() {
        let t = SubjectTemplate::parse("cdc.{table}").unwrap();
        for bad in ["a.b", "a b", "*", ">", ""] {
            let mut c = change("main", 1, 1);
            c.table = bad.into();
            let msg = fatal_msg(t.render(&c).unwrap_err());
            assert!(msg.contains(&format!("cdc.{bad}")), "{bad:?}: {msg}");
            assert!(msg.contains("table"), "{msg}");
        }
    }

    #[test]
    fn valid_subject_rules() {
        for bad in ["", "a..b", ".a", "a.", "a b", "a.*", "a.>", "$JS.x"] {
            assert!(valid_subject(bad).is_err(), "{bad:?}");
        }
        assert!(valid_subject(&"a".repeat(1025)).is_err());
        assert!(valid_subject(&"a".repeat(1024)).is_ok());
        assert!(valid_subject("ünï.côdé").is_ok());
    }

    #[test]
    fn subject_matches_wildcards() {
        for (filter, subject, want) in [
            ("a.*", "a.b", true),
            ("a.*", "a.b.c", false),
            ("a.>", "a.b.c", true),
            ("a.>", "a", false),
            (">", "x", true),
            ("a.b", "a.b", true),
            ("a.b", "a.c", false),
            ("a.*.c", "a.b.c", true),
            ("a.b.c", "a.b", false),
        ] {
            assert_eq!(subject_matches(filter, subject), want, "{filter} {subject}");
        }
    }
}
