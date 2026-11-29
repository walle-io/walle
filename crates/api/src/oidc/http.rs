//! The HTTP client of the OIDC flow (D12): `openidconnect`'s [`AsyncHttpClient`] over walle's
//! own `reqwest`, so the crate's `reqwest` feature (and a second reqwest) stays off.
//!
//! It follows no redirect (the spec forbids following them for these endpoints, and it keeps
//! the IdP from steering walle at another host), gives up after [`TIMEOUT`], speaks TLS through
//! rustls, and reads at most [`MAX_BODY`] bytes of a response.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use openidconnect::{AsyncHttpClient, HttpRequest, HttpResponse};

/// How long one request to the provider may take.
pub const TIMEOUT: Duration = Duration::from_secs(10);

/// The largest response body read from the provider (discovery, keys, tokens, userinfo).
pub const MAX_BODY: usize = 1 << 20;

/// What went wrong with a request to the provider. Its text never holds a token or secret:
/// request bodies and headers are not part of it.
#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    #[error("cannot build the request: {0}")]
    Request(String),
    #[error("request to the identity provider failed: {0}")]
    Send(String),
    #[error("the identity provider's response is over {MAX_BODY} bytes")]
    TooLarge,
    #[error("cannot read the identity provider's response: {0}")]
    Body(String),
}

/// `reqwest` as the OIDC flow's HTTP client: no redirects, [`TIMEOUT`], rustls.
#[derive(Debug, Clone)]
pub struct HttpClient(pub reqwest::Client);

impl HttpClient {
    /// A client with no redirects and the [`TIMEOUT`].
    pub fn new() -> Result<Self, HttpError> {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(TIMEOUT)
            .connect_timeout(TIMEOUT)
            .build()
            .map(Self)
            .map_err(|e| HttpError::Request(e.to_string()))
    }
}

/// `error` without the URL's query, which can carry a code or a token.
fn describe(error: reqwest::Error) -> String {
    error.without_url().to_string()
}

impl<'c> AsyncHttpClient<'c> for HttpClient {
    type Error = HttpError;
    type Future = Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send + 'c>>;

    fn call(&'c self, request: HttpRequest) -> Self::Future {
        Box::pin(async move {
            let request =
                reqwest::Request::try_from(request).map_err(|e| HttpError::Request(describe(e)))?;
            let mut response = self
                .0
                .execute(request)
                .await
                .map_err(|e| HttpError::Send(describe(e)))?;
            if response
                .content_length()
                .is_some_and(|len| len > MAX_BODY as u64)
            {
                return Err(HttpError::TooLarge);
            }
            let mut builder = openidconnect::http::Response::builder()
                .status(response.status())
                .version(response.version());
            for (name, value) in response.headers() {
                builder = builder.header(name, value);
            }
            let mut body = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|e| HttpError::Body(describe(e)))?
            {
                if body.len() + chunk.len() > MAX_BODY {
                    return Err(HttpError::TooLarge);
                }
                body.extend_from_slice(&chunk);
            }
            builder
                .body(body)
                .map_err(|e| HttpError::Body(e.to_string()))
        })
    }
}
