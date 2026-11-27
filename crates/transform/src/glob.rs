//! Schema-qualified globs: `schema_glob.table_glob`, where `*` matches any run of characters
//! except `.` and `?` matches one character except `.`. Matching is case-sensitive.

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Glob {
    namespace: Vec<char>,
    table: Vec<char>,
}

impl Glob {
    pub(crate) fn parse(p: &str) -> Result<Glob, String> {
        let mut parts = p.split('.');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(ns), Some(table), None) if ns.is_empty() || table.is_empty() => {
                Err(format!("pattern {p:?}: schema and table must not be empty"))
            }
            (Some(ns), Some(table), None) => Ok(Glob {
                namespace: ns.chars().collect(),
                table: table.chars().collect(),
            }),
            _ => Err(format!(
                "pattern {p:?} must be schema-qualified, e.g. public.users or public.*"
            )),
        }
    }

    pub(crate) fn matches(&self, namespace: &str, table: &str) -> bool {
        segment_matches(&self.namespace, namespace) && segment_matches(&self.table, table)
    }
}

/// Matches one segment without allocating. A name containing `.` can never match (neither `*`
/// nor `?` cross it).
fn segment_matches(pattern: &[char], text: &str) -> bool {
    let next = |at: usize| text[at..].chars().next();
    let (mut p, mut t) = (0, 0);
    // Resume point after the most recent `*`: (pattern index after it, text byte offset).
    let mut star: Option<(usize, usize)> = None;
    while t < text.len() {
        let Some(c) = next(t) else { return false };
        match pattern.get(p) {
            Some('*') => {
                star = Some((p + 1, t));
                p += 1;
            }
            Some(&pc) if c != '.' && (pc == '?' || pc == c) => {
                p += 1;
                t += c.len_utf8();
            }
            _ => match star {
                Some((sp, st)) => {
                    let Some(sc) = next(st) else { return false };
                    if sc == '.' {
                        return false;
                    }
                    star = Some((sp, st + sc.len_utf8()));
                    p = sp;
                    t = st + sc.len_utf8();
                }
                None => return false,
            },
        }
    }
    pattern[p..].iter().all(|&c| c == '*')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn g(p: &str) -> Glob {
        Glob::parse(p).unwrap()
    }

    #[test]
    fn empty_schema_or_table_is_rejected() {
        for p in ["public.", ".users", "."] {
            let e = Glob::parse(p).unwrap_err();
            assert!(e.contains("schema and table must not be empty"), "{p}: {e}");
        }
        assert!(Glob::parse("public.*").is_ok());
    }

    #[test]
    fn glob_star_does_not_cross_dot() {
        let glob = g("public.*");
        assert!(glob.matches("public", "users"));
        assert!(glob.matches("public", ""));
        assert!(!glob.matches("public2", "users"));
        assert!(!glob.matches("public", "a.b"));
        assert!(g("p*.u*").matches("public", "users"));
        assert!(g("*.*_audit").matches("a", "x_audit"));
        assert!(!g("*.*_audit").matches("a", "x_audits"));
    }

    #[test]
    fn glob_question_mark() {
        let glob = g("public.user?");
        assert!(glob.matches("public", "users"));
        assert!(!glob.matches("public", "user"));
        assert!(!glob.matches("public", "userss"));
    }

    #[test]
    fn glob_question_mark_matches_one_whole_character() {
        assert!(g("public.caf?").matches("public", "caf\u{e9}"));
        assert!(!g("public.caf??").matches("public", "caf\u{e9}"));
        assert!(g("public.*\u{e9}").matches("public", "caf\u{e9}"));
    }

    #[test]
    fn glob_is_case_sensitive_and_exact() {
        assert!(!g("public.users").matches("public", "Users"));
        assert!(g("public.users").matches("public", "users"));
        assert!(!g("public.users").matches("public", "users2"));
    }

    #[test]
    fn glob_requires_one_dot() {
        for bad in ["users", "a.b.c", ""] {
            let err = Glob::parse(bad).unwrap_err();
            assert!(err.contains("schema-qualified"), "{err}");
        }
    }
}
