//! Keeping credentials out of error messages.

/// `s` with any URL credentials replaced by `***`, for error messages that may quote a URL a user
/// wrote, parsable or not.
///
/// In each `scheme://...` the credentials are everything between `://` and the LAST `@` of the
/// token (a token ends at whitespace or a quote character). The last `@`, not the first
/// delimiter, because a password may hold raw `/`, `?`, `#` or `\`, which a URL parser reads as
/// the end of the authority (for `http(s)`, `\` counts as `/`). Redacting too much (an `@` in a
/// path) is harmless; too little leaks a secret. In text without `://`, a whitespace-separated
/// token shaped `user:pass@host` has everything before its last `@` replaced.
pub(crate) fn redact_userinfo(s: &str) -> String {
    if s.contains("://") {
        return redact_urls(s);
    }
    // No scheme: per whitespace-separated token, only a `user:pass@host` shape is redacted, so
    // text like an SSO ARN (`.../jane@example.com`) or `user/jane@corp` stays readable.
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while !rest.is_empty() {
        let ws = rest.starts_with(char::is_whitespace);
        let end = rest
            .find(|c: char| c.is_whitespace() != ws)
            .unwrap_or(rest.len());
        let (piece, tail) = rest.split_at(end);
        if ws {
            out.push_str(piece);
        } else {
            out.push_str(&redact_bare_token(piece));
        }
        rest = tail;
    }
    out
}

/// `user:pass@host...` (a `:` before the last `@`, and a user, the text before the first `:`,
/// holding no `/`) has everything before the last `@` replaced; any other token is unchanged. An
/// ARN (`arn:...`, which has colons, slashes and an `@` for an SSO identity) is not userinfo.
fn redact_bare_token(token: &str) -> String {
    let bare = token.trim_start_matches(['"', '\'', '`', '(', '[']);
    if bare.starts_with("arn:") {
        return token.to_owned();
    }
    match token.rfind('@') {
        Some(at) => match token[..at].split_once(':') {
            Some((user, _)) if !user.contains('/') => format!("***{}", &token[at..]),
            _ => token.to_owned(),
        },
        None => token.to_owned(),
    }
}

fn redact_urls(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(start) = rest.find("://") {
        let (head, tail) = rest.split_at(start + 3);
        out.push_str(head);
        let end = tail
            .find(|c: char| matches!(c, '"' | '\'' | '`') || c.is_whitespace())
            .unwrap_or(tail.len());
        match tail[..end].rfind('@') {
            Some(at) => {
                out.push_str("***");
                rest = &tail[at..];
            }
            None => rest = tail,
        }
    }
    out.push_str(rest);
    out
}

/// `text` without any of `secrets` (literally) or URL credentials. The literal secrets go first:
/// URL redaction could cut a password in two and leave a part.
pub(crate) fn scrub_text(secrets: &[String], text: &str) -> String {
    let mut text = text.to_owned();
    for secret in secrets {
        text = text.replace(secret.as_str(), "***");
    }
    redact_userinfo(&text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_userinfo_hides_url_credentials() {
        for (input, want) in [
            ("https://u:secret@h/1/q", "https://***@h/1/q"),
            ("ftp://u:secret@h:99999/q", "ftp://***@h:99999/q"),
            ("https://h/1/q", "https://h/1/q"),
            ("u:secret@h/q", "***@h/q"),
            ("no url here", "no url here"),
            (
                "invalid value: string \"http://a:secret@h:99999\", expected x; and http://b:pw@g/",
                "invalid value: string \"http://***@h:99999\", expected x; and http://***@g/",
            ),
        ] {
            assert_eq!(redact_userinfo(input), want, "{input}");
        }
    }

    /// Text without a scheme: only `user:pass@host` tokens are redacted.
    #[test]
    fn redact_userinfo_leaves_identities_and_arns_alone() {
        for same in [
            "arn:aws:sts::123:assumed-role/AWSReservedSSO_X/jane@example.com",
            "User: arn:aws:iam::123:user/jane@corp is not authorized to perform: sqs:SendMessage",
            "NOPERM jane@corp has no permissions",
        ] {
            assert_eq!(redact_userinfo(same), same);
        }
        assert_eq!(
            redact_userinfo("login u:secret@host failed"),
            "login ***@host failed"
        );
        assert_eq!(redact_userinfo("u:secret@host"), "***@host");
    }

    /// A password with a raw `/`, `?`, `#` or `\` (a URL parser ends the authority there).
    #[test]
    fn redact_userinfo_handles_delimiters_in_the_password() {
        for url in [
            "https://u:pa/ss@h/q",
            "https://u:pa?ss@h/q",
            "https://u:pa#ss@h/q",
            "https://u:pa\\ss@h/q",
            "http://u:pa/ss@h:99999/q",
        ] {
            let out = redact_userinfo(&format!("bad url {url} here"));
            assert!(
                !out.contains("pa") && !out.contains("ss@") && !out.contains("u:"),
                "{url} -> {out}"
            );
            assert!(
                out.starts_with("bad url ") && out.ends_with("/q here"),
                "{out}"
            );
        }
    }
}
