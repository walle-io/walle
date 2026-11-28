//! Connection URLs as they may be printed: without the password.

/// `url` without its password: user, host, port and path stay, and of the query only `sslmode`
/// (the rest may carry secrets, e.g. `sslpassword`). An unparseable URL becomes
/// `"<unparseable url>"`, since its text may hold the password.
pub fn redact_url(url: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(url) else {
        return "<unparseable url>".into();
    };
    // Cannot fail for a URL that has a host; one without cannot hold a password either.
    let _ = parsed.set_password(None);
    let sslmode = parsed
        .query_pairs()
        .find(|(key, _)| key == "sslmode")
        .map(|(_, value)| value.into_owned());
    parsed.set_query(None);
    if let Some(sslmode) = sslmode {
        parsed.query_pairs_mut().append_pair("sslmode", &sslmode);
    }
    parsed.to_string()
}

/// The password of `url` as written and percent-decoded, for scrubbing it from error texts.
pub(crate) fn passwords(url: &str) -> Vec<String> {
    let Ok(parsed) = url::Url::parse(url) else {
        return Vec::new();
    };
    let Some(raw) = parsed.password().filter(|p| !p.is_empty()) else {
        return Vec::new();
    };
    let decoded = percent_decode(raw);
    let mut found = vec![raw.to_owned()];
    if decoded != raw {
        found.push(decoded);
    }
    found
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| char::from(b).to_digit(16);
        match bytes[i] {
            b'%' if i + 2 < bytes.len()
                && hex(bytes[i + 1]).is_some()
                && hex(bytes[i + 2]).is_some() =>
            {
                out.push(
                    (hex(bytes[i + 1]).unwrap_or(0) * 16 + hex(bytes[i + 2]).unwrap_or(0)) as u8,
                );
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_drops_password() {
        assert_eq!(
            redact_url("postgres://walle:s3cret@db.example:5433/app"),
            "postgres://walle@db.example:5433/app"
        );
    }

    #[test]
    fn redact_keeps_sslmode_drops_other_query() {
        assert_eq!(
            redact_url(
                "postgres://u:p@h/db?sslmode=require&sslpassword=hunter2&application_name=x"
            ),
            "postgres://u@h/db?sslmode=require"
        );
        assert_eq!(
            redact_url("postgres://u:p@h/db?sslpassword=hunter2"),
            "postgres://u@h/db"
        );
    }

    #[test]
    fn redact_unparseable() {
        assert_eq!(redact_url("not a url with s3cret"), "<unparseable url>");
    }

    #[test]
    fn passwords_include_the_decoded_form() {
        assert_eq!(passwords("postgres://u:p%40ss@h/db"), ["p%40ss", "p@ss"]);
        assert!(passwords("postgres://u@h/db").is_empty());
    }
}
