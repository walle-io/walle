//! The sign-in flow's state between `/auth/login` and `/auth/callback` (D10), and `return_to`.
//!
//! The session cookie is `SameSite=Strict`, so it is not sent on the IdP's cross-site redirect
//! back to the callback. The state, nonce, PKCE verifier and `return_to` therefore travel in a
//! separate flow cookie: `__Host-walle_oidc` (`walle_oidc` when not `Secure`), `HttpOnly`,
//! `SameSite=Lax`, `Max-Age=600`, encrypted and authenticated with the session key through the
//! `cookie` crate's private jar. Its path is `/`: the `__Host-` prefix requires it, and browsers
//! refuse a `__Host-` cookie with any other path.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::{HeaderMap, HeaderValue, header};
use cookie::{Cookie, CookieJar, Key, SameSite};
use serde::{Deserialize, Serialize};

/// The flow cookie's name when it is `Secure`.
pub const SECURE_COOKIE: &str = "__Host-walle_oidc";

/// The flow cookie's name when it is not: the `__Host-` prefix requires `Secure`.
pub const COOKIE: &str = "walle_oidc";

/// How long a sign-in may take between `/auth/login` and the callback.
pub const MAX_AGE: Duration = Duration::from_secs(600);

/// The longest `return_to` kept; as the UI's `MAX_RETURN_TO`.
pub const MAX_RETURN_TO: usize = 2048;

/// What the callback needs from the login that started the flow. Never logged: its `Debug`
/// shows `return_to` only.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowCookie {
    pub state: String,
    pub nonce: String,
    pub pkce_verifier: String,
    /// A sanitized path ([`sanitize_return_to`]).
    pub return_to: String,
    /// When the flow stops being accepted, unix seconds: `Max-Age` is only the browser's to
    /// keep, so the callback checks it too.
    pub expires_at: u64,
}

impl std::fmt::Debug for FlowCookie {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlowCookie")
            .field("return_to", &self.return_to)
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The flow cookie's name.
pub fn cookie_name(secure: bool) -> &'static str {
    if secure { SECURE_COOKIE } else { COOKIE }
}

impl FlowCookie {
    /// A flow that expires [`MAX_AGE`] from now.
    pub fn new(state: String, nonce: String, pkce_verifier: String, return_to: String) -> Self {
        Self {
            state,
            nonce,
            pkce_verifier,
            return_to,
            expires_at: now_secs() + MAX_AGE.as_secs(),
        }
    }

    /// Whether the flow has expired.
    pub fn expired(&self) -> bool {
        now_secs() >= self.expires_at
    }

    /// The `Set-Cookie` value that stores this flow, sealed under `key`.
    pub fn seal(&self, key: &Key, secure: bool) -> HeaderValue {
        let value = serde_json::to_string(self).unwrap_or_default();
        let cookie = Cookie::build((cookie_name(secure), value))
            .http_only(true)
            .secure(secure)
            .same_site(SameSite::Lax)
            .path("/")
            .max_age(cookie::time::Duration::seconds(MAX_AGE.as_secs() as i64))
            .build();
        let mut jar = CookieJar::new();
        jar.private_mut(key).add(cookie);
        set_cookie(&jar)
    }

    /// The flow in `headers`' cookies, when one decrypts under `key` and parses.
    pub fn open(headers: &HeaderMap, key: &Key, secure: bool) -> Option<Self> {
        let name = cookie_name(secure);
        let mut jar = CookieJar::new();
        for value in headers.get_all(header::COOKIE) {
            let Ok(value) = value.to_str() else { continue };
            for cookie in Cookie::split_parse(value).flatten() {
                if cookie.name() == name {
                    jar.add_original(cookie.into_owned());
                }
            }
        }
        let cookie = jar.private(key).get(name)?;
        serde_json::from_str(cookie.value()).ok()
    }

    /// The `Set-Cookie` value that removes the flow cookie.
    pub fn clear(secure: bool) -> HeaderValue {
        let cookie = Cookie::build((cookie_name(secure), ""))
            .http_only(true)
            .secure(secure)
            .same_site(SameSite::Lax)
            .path("/")
            .max_age(cookie::time::Duration::ZERO)
            .expires(cookie::time::OffsetDateTime::UNIX_EPOCH)
            .build();
        HeaderValue::from_str(&cookie.to_string()).unwrap_or(HeaderValue::from_static(""))
    }
}

/// The one cookie `jar` added, as a `Set-Cookie` value.
fn set_cookie(jar: &CookieJar) -> HeaderValue {
    jar.delta()
        .next()
        .and_then(|cookie| HeaderValue::from_str(&cookie.to_string()).ok())
        .unwrap_or(HeaderValue::from_static(""))
}

/// Whether `value` has a C0 control character, DEL or `\` (read as `/` by browsers).
fn has_control_or_backslash(value: &str) -> bool {
    value
        .chars()
        .any(|c| c < '\u{20}' || c == '\u{7f}' || c == '\\')
}

/// Where to go after sign-in, by the UI's `safeReturnTo` rules: `raw` as a path on this origin
/// (path, query and fragment), or `/` for anything else. Refuses other origins, `//` and `/\`
/// tricks, control characters, an encoded leading slash or backslash (`/%2F%2Fhost`, which a
/// server that decodes it reads as `//host`) and values over [`MAX_RETURN_TO`] bytes.
pub fn sanitize_return_to(raw: Option<&str>) -> String {
    const ROOT: &str = "/";
    let Some(raw) = raw else {
        return ROOT.into();
    };
    if raw.len() > MAX_RETURN_TO
        || !raw.starts_with('/')
        || raw.starts_with("//")
        || has_control_or_backslash(raw)
    {
        return ROOT.into();
    }
    // Resolved against a fixed origin: anything that leaves it is refused.
    let Ok(base) = url::Url::parse("http://walle.invalid/") else {
        return ROOT.into();
    };
    let Ok(url) = base.join(raw) else {
        return ROOT.into();
    };
    if url.origin() != base.origin() {
        return ROOT.into();
    }
    let Ok(decoded) = percent_encoding::percent_decode_str(url.path()).decode_utf8() else {
        return ROOT.into();
    };
    if decoded.starts_with("//") || decoded.contains('\\') {
        return ROOT.into();
    }
    let mut path = url.path().to_owned();
    if let Some(query) = url.query() {
        path.push('?');
        path.push_str(query);
    }
    if let Some(fragment) = url.fragment() {
        path.push('#');
        path.push_str(fragment);
    }
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn return_to_is_sanitized() {
        for (raw, expected) in [
            // Review Focus 1: every one lands on `/`.
            (Some("//evil.example"), "/"),
            (Some("/\\evil.example"), "/"),
            (Some("https://evil.example"), "/"),
            (Some("/%2F%2Fevil.example"), "/"),
            (Some("/%2f%2fevil.example"), "/"),
            (Some("/%5Cevil.example"), "/"),
            (Some("\\\\evil.example"), "/"),
            (Some("/\tevil"), "/"),
            (Some("/a\nb"), "/"),
            (Some("/a\u{7f}"), "/"),
            (Some("javascript:alert(1)"), "/"),
            (Some("evil.example"), "/"),
            (Some(""), "/"),
            (None, "/"),
            (Some("/%ff"), "/"),
            // Kept.
            (
                Some("/pipelines/orders?tab=dlq"),
                "/pipelines/orders?tab=dlq",
            ),
            (Some("/"), "/"),
            (Some("/pipelines/a#top"), "/pipelines/a#top"),
            (Some("/a/../b"), "/b"),
            (Some("/pipelines/%2Fx"), "/pipelines/%2Fx"),
        ] {
            assert_eq!(sanitize_return_to(raw), expected, "{raw:?}");
        }
        // A 2 KB path is dropped; one at the limit is kept.
        let long = format!("/{}", "a".repeat(MAX_RETURN_TO));
        assert_eq!(sanitize_return_to(Some(&long)), "/");
        let limit = format!("/{}", "a".repeat(MAX_RETURN_TO - 1));
        assert_eq!(sanitize_return_to(Some(&limit)), limit);
    }

    fn headers(set_cookie: &HeaderValue) -> HeaderMap {
        let pair = set_cookie.to_str().unwrap().split(';').next().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::COOKIE, HeaderValue::from_str(pair).unwrap());
        headers
    }

    #[test]
    fn flow_cookie_round_trips_and_rejects_tampering() {
        let key = Key::from(&[9u8; 64]);
        let flow = FlowCookie::new(
            "state-1".into(),
            "nonce-1".into(),
            "verifier-1".into(),
            "/pipelines/a".into(),
        );
        let sealed = flow.seal(&key, true);
        let text = sealed.to_str().unwrap();
        assert!(text.starts_with("__Host-walle_oidc="), "{text}");
        for attribute in [
            "HttpOnly",
            "Secure",
            "SameSite=Lax",
            "Path=/",
            "Max-Age=600",
        ] {
            assert!(text.contains(attribute), "{attribute}: {text}");
        }
        // Encrypted: none of it is readable.
        for secret in ["state-1", "nonce-1", "verifier-1", "pipelines"] {
            assert!(!text.contains(secret), "{secret}: {text}");
        }
        assert_eq!(
            FlowCookie::open(&headers(&sealed), &key, true),
            Some(flow.clone())
        );
        assert!(!format!("{flow:?}").contains("verifier-1"));

        // Another key, another name, or a changed byte: nothing.
        assert_eq!(
            FlowCookie::open(&headers(&sealed), &Key::from(&[8u8; 64]), true),
            None
        );
        assert_eq!(FlowCookie::open(&headers(&sealed), &key, false), None);
        let pair = text.split(';').next().unwrap();
        let (name, value) = pair.split_once('=').unwrap();
        let mut bytes = value.as_bytes().to_vec();
        let last = bytes.len() - 2;
        bytes[last] = if bytes[last] == b'A' { b'B' } else { b'A' };
        let tampered = format!("{name}={}", String::from_utf8(bytes).unwrap());
        let mut map = HeaderMap::new();
        map.insert(header::COOKIE, HeaderValue::from_str(&tampered).unwrap());
        assert_eq!(FlowCookie::open(&map, &key, true), None);
        // A plain, unsealed value is not accepted either.
        let plain = format!("{name}={}", serde_json::to_string(&flow).unwrap());
        let mut map = HeaderMap::new();
        map.insert(header::COOKIE, HeaderValue::from_str(&plain).unwrap());
        assert_eq!(FlowCookie::open(&map, &key, true), None);

        // Without `Secure` the name has no prefix.
        let insecure = flow.seal(&key, false);
        assert!(insecure.to_str().unwrap().starts_with("walle_oidc="));
        assert!(!insecure.to_str().unwrap().contains("Secure"));
        assert_eq!(
            FlowCookie::open(&headers(&insecure), &key, false),
            Some(flow.clone())
        );

        let clear = FlowCookie::clear(true);
        let clear = clear.to_str().unwrap();
        assert!(clear.starts_with("__Host-walle_oidc=;"), "{clear}");
        assert!(clear.contains("Max-Age=0"), "{clear}");
        assert!(clear.contains("Path=/"), "{clear}");

        assert!(!flow.expired());
        let old = FlowCookie {
            expires_at: now_secs() - 1,
            ..flow
        };
        assert!(old.expired());
    }
}
