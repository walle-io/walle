//! Name templates: a destination name (a Redis stream key, later a topic or index name) built
//! from a change. No value validation: the sink checks the rendered name against its own rules.

use std::borrow::Cow;

use crate::Change;
use crate::group_key::key_token;
use crate::sink::SinkError;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Lit(String),
    Source,
    Namespace,
    Table,
    Key,
}

/// Literal text with the placeholders `{source}`, `{namespace}`, `{schema}` (an alias of
/// `{namespace}`), `{table}` and `{key}` ([`key_token`]). `{{` and `}}` are literal braces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameTemplate {
    /// Adjacent literal text is one part, so a static template has at most one.
    parts: Vec<Part>,
}

impl NameTemplate {
    /// Parse a template. An unknown placeholder or an unbalanced brace is `Fatal`.
    pub fn parse(s: &str) -> Result<NameTemplate, SinkError> {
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
                    return Err(SinkError::fatal(format!(
                        "name template {s:?}: unbalanced '}}' (write '}}}}' for a literal brace)"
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
                        return Err(SinkError::fatal(format!(
                            "name template {s:?}: unbalanced '{{' (write '{{{{' for a literal brace)"
                        )));
                    }
                    let part = match name.as_str() {
                        "source" => Part::Source,
                        "namespace" | "schema" => Part::Namespace,
                        "table" => Part::Table,
                        "key" => Part::Key,
                        _ => {
                            return Err(SinkError::fatal(format!(
                                "name template {s:?}: unknown placeholder {{{name}}} \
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
        Ok(NameTemplate { parts })
    }

    /// Whether the template has no placeholders: every change gets the same name.
    pub fn is_static(&self) -> bool {
        self.parts.iter().all(|p| matches!(p, Part::Lit(_)))
    }

    /// The name for `c`: borrowed for a static template.
    pub fn render(&self, c: &Change) -> Cow<'_, str> {
        match self.parts.as_slice() {
            [] => return Cow::Borrowed(""),
            [Part::Lit(l)] => return Cow::Borrowed(l),
            _ => {}
        }
        let mut out = String::new();
        for part in &self.parts {
            match part {
                Part::Lit(l) => out.push_str(l),
                Part::Source => out.push_str(&c.source_id.0),
                Part::Namespace => out.push_str(&c.namespace),
                Part::Table => out.push_str(&c.table),
                Part::Key => out.push_str(&key_token(c)),
            }
        }
        Cow::Owned(out)
    }

    /// The template with each placeholder as `wildcard`, for matching every name it renders.
    pub fn pattern(&self, wildcard: &str) -> String {
        self.parts
            .iter()
            .map(|p| match p {
                Part::Lit(l) => l.as_str(),
                _ => wildcard,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::*;
    use crate::group_key::{key_token, test_change};
    use crate::sink::ErrorClass;

    fn fatal_msg(e: SinkError) -> String {
        assert_eq!(e.class, ErrorClass::Fatal);
        e.message
    }

    #[test]
    fn name_template_renders_placeholders() {
        let mut c = test_change("main", 1, 7);
        c.table = "users".into();
        let t = NameTemplate::parse("cdc.{source}.{namespace}.{table}.{key}").unwrap();
        assert_eq!(
            t.render(&c),
            format!("cdc.main.public.users.{}", key_token(&c))
        );
        // No whole-token rule: placeholders and literals can touch.
        let t = NameTemplate::parse("{source}{table}_x").unwrap();
        assert_eq!(t.render(&c), "mainusers_x");
    }

    #[test]
    fn schema_alias() {
        let c = test_change("main", 1, 7);
        let schema = NameTemplate::parse("s:{schema}").unwrap();
        let namespace = NameTemplate::parse("s:{namespace}").unwrap();
        assert_eq!(schema.render(&c), "s:public");
        assert_eq!(schema, namespace);
    }

    #[test]
    fn literal_braces() {
        let c = test_change("main", 1, 7);
        let t = NameTemplate::parse("{{x}}-{table}").unwrap();
        assert_eq!(t.render(&c), "{x}-t");
        let t = NameTemplate::parse("{{}}").unwrap();
        assert!(t.is_static());
        assert_eq!(t.render(&c), "{}");
    }

    #[test]
    fn unknown_placeholder_fatal() {
        for (template, name) in [
            ("cdc.{bogus}", "{bogus}"),
            ("{}", "{}"),
            ("{Table}", "{Table}"),
        ] {
            let msg = fatal_msg(NameTemplate::parse(template).unwrap_err());
            assert!(msg.contains(name), "{template}: {msg}");
            assert!(msg.contains(&format!("{template:?}")), "{template}: {msg}");
        }
    }

    #[test]
    fn unbalanced_fatal() {
        for template in ["cdc.{table", "{", "cdc}", "}", "a}b{table}"] {
            let msg = fatal_msg(NameTemplate::parse(template).unwrap_err());
            assert!(msg.contains("unbalanced"), "{template}: {msg}");
        }
    }

    #[test]
    fn static_template_borrows() {
        let c = test_change("main", 1, 7);
        let t = NameTemplate::parse("orders").unwrap();
        assert!(t.is_static());
        assert!(matches!(t.render(&c), Cow::Borrowed("orders")));
        let empty = NameTemplate::parse("").unwrap();
        assert!(empty.is_static());
        assert!(matches!(empty.render(&c), Cow::Borrowed("")));
        assert!(!NameTemplate::parse("o.{table}").unwrap().is_static());
    }

    #[test]
    fn pattern_uses_wildcard() {
        let t = NameTemplate::parse("cdc.{source}.{schema}.{table}.{key}").unwrap();
        assert_eq!(t.pattern("*"), "cdc.*.*.*.*");
        let t = NameTemplate::parse("{{a}}:{table}").unwrap();
        assert_eq!(t.pattern("#"), "{a}:#");
        assert_eq!(
            NameTemplate::parse("orders").unwrap().pattern("*"),
            "orders"
        );
    }
}
