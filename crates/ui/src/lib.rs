//! The web UI: `ui/dist` embedded in the binary and served with an SPA fallback (D3, D4).
//!
//! `build.rs` points rust-embed at `ui/dist`, or at the committed placeholder page when it is not
//! built. Debug builds read the files from disk, so `bun run build` shows a change without
//! recompiling.

use std::borrow::Cow;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, HeaderValue, Method, Response, StatusCode, Uri, header};

/// The Content Security Policy sent with every UI response (D4).
pub const CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; manifest-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'";

const IMMUTABLE: &str = "public, max-age=31536000, immutable";
const NOT_FOUND_BODY: &str = "not found";

// `struct Assets`, a `RustEmbed` over `ui/dist` or the placeholder, written by build.rs.
include!(concat!(env!("OUT_DIR"), "/assets.rs"));

/// Whether the embedded files are the committed placeholder, not a built `ui/dist`.
pub fn is_placeholder() -> bool {
    env!("WALLE_UI_PLACEHOLDER") == "1"
}

/// A service for every path, meant to be the app's fallback: `GET` and `HEAD` only.
pub fn router() -> Router {
    Router::new().fallback(serve)
}

async fn serve(method: Method, uri: Uri, headers: HeaderMap) -> Response<Body> {
    let head = method == Method::HEAD;
    if method != Method::GET && !head {
        let mut response = plain(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        response
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        return response;
    }
    let path = uri.path().trim_start_matches('/');
    if !is_servable_path(path) {
        return plain(StatusCode::NOT_FOUND, NOT_FOUND_BODY);
    }
    let name = if path.is_empty() { "index.html" } else { path };
    // `.br` files are served as the variant of their source, never as themselves.
    let found = (!name.ends_with(".br"))
        .then(|| Assets::get(name))
        .flatten();
    let (name, immutable) = match found {
        Some(_) => (name, name.starts_with("assets/")),
        // The SPA fallback: a page navigation to a client route gets the app. A missing file
        // never gets HTML, which a browser would then cache as a script or stylesheet.
        None if !name.starts_with("assets/") && accepts_html(&headers) => ("index.html", false),
        None => return plain(StatusCode::NOT_FOUND, NOT_FOUND_BODY),
    };
    let Some(file) = Assets::get(name) else {
        return plain(StatusCode::NOT_FOUND, NOT_FOUND_BODY);
    };
    let mime = file.metadata.mimetype().to_owned();
    let brotli = if accepts_brotli(&headers) {
        Assets::get(&format!("{name}.br"))
    } else {
        None
    };
    let compressible = brotli.is_some() || Assets::get(&format!("{name}.br")).is_some();
    let (file, encoded) = match brotli {
        Some(variant) => (variant, true),
        None => (file, false),
    };

    let etag = format!("\"{}\"", hex(&file.metadata.sha256_hash()));
    let mut builder = Response::builder().header(header::ETAG, &etag).header(
        header::CACHE_CONTROL,
        if immutable { IMMUTABLE } else { "no-cache" },
    );
    if compressible {
        builder = builder.header(header::VARY, "Accept-Encoding");
    }
    let not_modified = matches_etag(&headers, &etag);
    if !not_modified {
        builder = builder.header(header::CONTENT_TYPE, content_type(&mime));
        if encoded {
            builder = builder.header(header::CONTENT_ENCODING, "br");
        }
    }
    let body = if not_modified || head {
        Body::empty()
    } else {
        Body::from(match file.data {
            Cow::Borrowed(bytes) => Bytes::from_static(bytes),
            Cow::Owned(bytes) => Bytes::from(bytes),
        })
    };
    let mut response = builder
        .status(if not_modified {
            StatusCode::NOT_MODIFIED
        } else {
            StatusCode::OK
        })
        .body(body)
        .expect("static header names and valid values");
    security_headers(response.headers_mut());
    response
}

/// No empty-segment tricks: no `..`, no hidden files (such as `.vite/manifest.json`), no
/// backslashes and no NUL.
fn is_servable_path(path: &str) -> bool {
    !path.contains(['\\', '\0'])
        && path
            .split('/')
            .all(|segment| !segment.starts_with('.') && segment != "..")
}

fn accepts_html(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|item| {
            item.split(';')
                .next()
                .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/html"))
        })
}

fn accepts_brotli(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT_ENCODING)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|item| {
            let mut parts = item.split(';');
            let coding = parts.next().unwrap_or_default().trim();
            let refused = parts.any(|param| {
                param
                    .trim()
                    .strip_prefix("q=")
                    .is_some_and(|q| q.trim().parse::<f32>().is_ok_and(|q| q == 0.0))
            });
            coding.eq_ignore_ascii_case("br") && !refused
        })
}

/// Whether `If-None-Match` lists `etag` (weakly) or `*`.
fn matches_etag(headers: &HeaderMap, etag: &str) -> bool {
    headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .any(|candidate| candidate == "*" || candidate.trim_start_matches("W/") == etag)
}

fn content_type(mime: &str) -> String {
    if mime.starts_with("text/") {
        format!("{mime}; charset=utf-8")
    } else {
        mime.to_owned()
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

fn plain(status: StatusCode, text: &'static str) -> Response<Body> {
    let mut response = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(text))
        .expect("static headers");
    security_headers(response.headers_mut());
    response
}

fn security_headers(headers: &mut HeaderMap) {
    for (name, value) in [
        (header::CONTENT_SECURITY_POLICY, CSP),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
        (
            header::HeaderName::from_static("cross-origin-opener-policy"),
            "same-origin",
        ),
        (
            header::HeaderName::from_static("permissions-policy"),
            "camera=(), microphone=(), geolocation=()",
        ),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Method, Request, Response, StatusCode};
    use tower::ServiceExt as _;

    async fn call(method: Method, path: &str, headers: &[(&str, &str)]) -> Response<Body> {
        let mut request = Request::builder().method(method).uri(path);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        router()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    async fn get(path: &str, headers: &[(&str, &str)]) -> Response<Body> {
        call(Method::GET, path, headers).await
    }

    fn header_of<'a>(response: &'a Response<Body>, name: &str) -> &'a str {
        response.headers()[name].to_str().unwrap()
    }

    async fn body(response: Response<Body>) -> Vec<u8> {
        axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec()
    }

    /// The first `/assets/` file the page links, with the extension `ext`.
    async fn linked_asset(ext: &str) -> String {
        let index = String::from_utf8(body(get("/", &[]).await).await).unwrap();
        let start = index
            .match_indices("/assets/")
            .map(|(at, _)| &index[at..])
            .map(|rest| &rest[..rest.find('"').unwrap()])
            .find(|path| path.ends_with(ext))
            .unwrap_or_else(|| panic!("index.html links no {ext} asset"));
        start.to_owned()
    }

    #[tokio::test]
    async fn index_has_csp_and_no_cache() {
        let response = get("/", &[]).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(header_of(&response, "content-type").starts_with("text/html"));
        assert_eq!(header_of(&response, "content-security-policy"), CSP);
        assert_eq!(header_of(&response, "cache-control"), "no-cache");
        assert_eq!(header_of(&response, "x-content-type-options"), "nosniff");
        assert_eq!(header_of(&response, "referrer-policy"), "no-referrer");
        assert_eq!(
            header_of(&response, "cross-origin-opener-policy"),
            "same-origin"
        );
        assert_eq!(
            header_of(&response, "permissions-policy"),
            "camera=(), microphone=(), geolocation=()"
        );
    }

    #[tokio::test]
    async fn html_deep_link_falls_back_to_index() {
        let index = body(get("/", &[]).await).await;
        let response = get(
            "/pipelines/x/dlq",
            &[("accept", "text/html,application/xhtml+xml,*/*;q=0.8")],
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header_of(&response, "content-security-policy"), CSP);
        assert_eq!(header_of(&response, "cache-control"), "no-cache");
        assert_eq!(body(response).await, index);
    }

    #[tokio::test]
    async fn missing_asset_is_404_not_html() {
        for accept in [None, Some("*/*"), Some("text/html")] {
            let headers: Vec<_> = accept.map(|a| ("accept", a)).into_iter().collect();
            let response = get("/assets/nope.js", &headers).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{accept:?}");
            assert!(
                !header_of(&response, "content-type").contains("html"),
                "{accept:?}"
            );
            assert_eq!(header_of(&response, "content-security-policy"), CSP);
        }
    }

    #[tokio::test]
    async fn non_html_accept_is_404() {
        for accept in ["application/json", "*/*"] {
            let response = get("/whatever", &[("accept", accept)]).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{accept}");
        }
        assert_eq!(get("/whatever", &[]).await.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn etag_round_trip_is_304() {
        let first = get("/", &[]).await;
        let etag = header_of(&first, "etag").to_owned();
        assert!(etag.starts_with('"') && etag.ends_with('"'), "{etag}");

        let response = get("/", &[("if-none-match", &etag)]).await;
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(header_of(&response, "etag"), etag);
        assert_eq!(header_of(&response, "content-security-policy"), CSP);
        assert!(body(response).await.is_empty());

        let response = get("/", &[("if-none-match", "\"other\"")]).await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn brotli_served_when_accepted() {
        if is_placeholder() {
            eprintln!("skipped: the placeholder has no brotli variants; build ui/dist first");
            return;
        }
        let path = linked_asset(".js").await;
        let raw = get(&path, &[]).await;
        assert!(raw.headers().get("content-encoding").is_none());
        assert_eq!(header_of(&raw, "vary"), "Accept-Encoding");
        let raw_etag = header_of(&raw, "etag").to_owned();

        let response = get(&path, &[("accept-encoding", "gzip, br")]).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header_of(&response, "content-encoding"), "br");
        assert_eq!(header_of(&response, "vary"), "Accept-Encoding");
        assert!(header_of(&response, "content-type").contains("javascript"));
        assert_ne!(header_of(&response, "etag"), raw_etag);

        let response = get(&path, &[("accept-encoding", "gzip")]).await;
        assert!(response.headers().get("content-encoding").is_none());
        // The `.br` files are an implementation detail, never served as themselves.
        assert_eq!(
            get(&format!("{path}.br"), &[]).await.status(),
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn hashed_assets_are_immutable() {
        if is_placeholder() {
            eprintln!("skipped: the placeholder has no /assets; build ui/dist first");
            return;
        }
        let path = linked_asset(".js").await;
        let response = get(&path, &[]).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            header_of(&response, "cache-control"),
            "public, max-age=31536000, immutable"
        );
        let response = get("/theme-init.js", &[]).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header_of(&response, "cache-control"), "no-cache");
    }

    #[tokio::test]
    async fn post_is_405() {
        let response = call(Method::POST, "/", &[]).await;
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(header_of(&response, "allow"), "GET, HEAD");
        let response = call(Method::POST, "/pipelines/x", &[]).await;
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    }

    #[tokio::test]
    async fn head_has_headers_and_no_body() {
        let response = call(Method::HEAD, "/", &[]).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header_of(&response, "content-security-policy"), CSP);
        assert!(body(response).await.is_empty());
    }

    #[tokio::test]
    async fn traversal_and_hidden_files_are_404() {
        for path in [
            "/../Cargo.toml",
            "/assets/../index.html",
            "/.vite/manifest.json",
        ] {
            let response = get(path, &[("accept", "application/json")]).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[test]
    fn csp_is_the_decided_policy() {
        assert!(CSP.contains("default-src 'none'"));
        assert!(!CSP.contains("unsafe-inline"));
    }
}
