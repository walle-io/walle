//! Rate limits (D21), with `governor` keyed limiters:
//! - mutations per principal subject, checked by [`crate::context::ApiContext::mutate`] after
//!   authorization
//! - authentication failures per peer IP, counted by [`crate::auth::authenticate`]. Once a peer
//!   has used them up, its requests answer `429` without running the authenticators, until the
//!   limiter lets another failure through.
//!
//! Beyond either, the response is `429` with `Retry-After` in whole seconds, rounded up.
//!
//! Production limits run on governor's default clock; tests pass a `FakeRelativeClock`.

use std::collections::HashMap;
use std::net::IpAddr;
use std::num::NonZeroU32;
use std::sync::Mutex;
use std::time::Duration;

use governor::clock::{Clock, DefaultClock, Reference as _};
use governor::middleware::NoOpMiddleware;
use governor::state::keyed::DefaultKeyedStateStore;
use governor::{Quota, RateLimiter};
use opentelemetry::metrics::{Counter, Meter};

use crate::config::{ApiConfigError, RateLimitConfig};

/// Peers kept before expired entries are dropped (blocked peers, and failure states that are
/// back to fresh).
const MAX_KEYS: usize = 4096;

/// The `walle.api.rate_limited{limit}` counter on `meter`: requests answered `429`, with
/// `limit` `mutations` or `auth_failures`.
pub fn rate_limited_counter(meter: &Meter) -> Counter<u64> {
    meter
        .u64_counter("walle.api.rate_limited")
        .with_description("API requests refused by a rate limit")
        .build()
}

/// The limiters of one process. Shared through [`crate::state::ApiState`].
pub struct Limits<C: Clock = DefaultClock> {
    /// Keyed by principal subject. On the default clock this is
    /// `governor::DefaultKeyedRateLimiter<String>`.
    pub mutations:
        RateLimiter<String, DefaultKeyedStateStore<String>, C, NoOpMiddleware<C::Instant>>,
    /// Keyed by canonical peer IP (an IPv4-mapped IPv6 peer counts as its IPv4 address). On the
    /// default clock this is `governor::DefaultKeyedRateLimiter<IpAddr>`.
    pub auth_failures:
        RateLimiter<IpAddr, DefaultKeyedStateStore<IpAddr>, C, NoOpMiddleware<C::Instant>>,
    /// Peers whose failures are used up, with the instant the limiter lets another one through.
    /// governor has no check that leaves the state unchanged, so this is what lets a request be
    /// refused before it is authenticated.
    blocked: Mutex<HashMap<IpAddr, C::Instant>>,
}

impl Limits {
    /// The limits `config` describes, on governor's default clock.
    pub fn new(config: &RateLimitConfig) -> Result<Self, ApiConfigError> {
        Self::with_clock(config, DefaultClock::default())
    }
}

fn nonzero(name: &str, value: u32) -> Result<NonZeroU32, ApiConfigError> {
    NonZeroU32::new(value)
        .ok_or_else(|| ApiConfigError::Invalid(format!("api.rate_limit.{name} must be at least 1")))
}

impl<C: Clock + Clone> Limits<C> {
    /// The limits `config` describes, on `clock`.
    pub fn with_clock(config: &RateLimitConfig, clock: C) -> Result<Self, ApiConfigError> {
        let mutations = Quota::per_minute(nonzero(
            "mutations_per_minute",
            config.mutations_per_minute,
        )?)
        .allow_burst(nonzero("mutation_burst", config.mutation_burst)?);
        let auth_failures = Quota::per_minute(nonzero(
            "auth_failures_per_minute",
            config.auth_failures_per_minute,
        )?);
        Ok(Self {
            mutations: RateLimiter::new(
                mutations,
                DefaultKeyedStateStore::default(),
                clock.clone(),
            ),
            auth_failures: RateLimiter::new(
                auth_failures,
                DefaultKeyedStateStore::default(),
                clock,
            ),
            blocked: Mutex::new(HashMap::new()),
        })
    }

    /// Takes one mutation from `subject`'s budget; `Err` with how long until one is allowed.
    pub fn check_mutation(&self, subject: &str) -> Result<(), Duration> {
        self.mutations
            .check_key(&subject.to_owned())
            .map_err(|not_until| not_until.wait_time_from(self.mutations.clock().now()))
    }

    /// How long `peer` must wait before its next request is authenticated; `None` when it may
    /// be authenticated now. Changes no budget.
    pub fn auth_blocked(&self, peer: IpAddr) -> Option<Duration> {
        let peer = peer.to_canonical();
        let now = self.auth_failures.clock().now();
        let mut blocked = self.blocked.lock().unwrap_or_else(|e| e.into_inner());
        match blocked.get(&peer) {
            Some(until) if *until > now => Some(until.duration_since(now).into()),
            Some(_) => {
                blocked.remove(&peer);
                None
            }
            None => None,
        }
    }

    /// Counts one authentication failure of `peer`. `Some` with the wait when it was one too
    /// many: the peer is then blocked for that long.
    pub fn auth_failed(&self, peer: IpAddr) -> Option<Duration> {
        let peer = peer.to_canonical();
        if self.auth_failures.len() > MAX_KEYS {
            self.auth_failures.retain_recent();
            self.auth_failures.shrink_to_fit();
        }
        let not_until = self.auth_failures.check_key(&peer).err()?;
        let now = self.auth_failures.clock().now();
        let mut blocked = self.blocked.lock().unwrap_or_else(|e| e.into_inner());
        if blocked.len() > MAX_KEYS {
            blocked.retain(|_, until| *until > now);
        }
        blocked.insert(peer, not_until.earliest_possible());
        Some(not_until.wait_time_from(now))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::body::Body;
    use axum::extract::ConnectInfo;
    use axum::http::request::Parts;
    use axum::http::{Request, StatusCode, header};
    use governor::clock::FakeRelativeClock;
    use tower::ServiceExt as _;

    use super::*;
    use crate::auth::{AuthChain, AuthOutcome, Authenticator, Principal, PrincipalKind, Role};
    use crate::state::ApiState;

    fn fake() -> (Limits<FakeRelativeClock>, FakeRelativeClock) {
        let clock = FakeRelativeClock::default();
        let limits = Limits::with_clock(&RateLimitConfig::default(), clock.clone()).unwrap();
        (limits, clock)
    }

    #[test]
    fn mutation_burst_then_429_with_retry_after() {
        let (limits, clock) = fake();
        for i in 0..10 {
            assert_eq!(
                limits.check_mutation("token:ci-bot"),
                Ok(()),
                "mutation {i}"
            );
        }
        // 60 per minute: one more every second.
        assert_eq!(
            limits.check_mutation("token:ci-bot"),
            Err(Duration::from_secs(1))
        );
        clock.advance(Duration::from_millis(400));
        let wait = limits.check_mutation("token:ci-bot").unwrap_err();
        assert_eq!(wait, Duration::from_millis(600));
        clock.advance(wait);
        assert_eq!(limits.check_mutation("token:ci-bot"), Ok(()));
        assert!(limits.check_mutation("token:ci-bot").is_err());

        // The 429 the caller gets carries the wait in whole seconds, rounded up.
        let response =
            axum::response::IntoResponse::into_response(crate::error::ApiError::TooManyRequests {
                retry_after: Duration::from_millis(600),
            });
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[header::RETRY_AFTER], "1");
        let response =
            axum::response::IntoResponse::into_response(crate::error::ApiError::TooManyRequests {
                retry_after: Duration::from_millis(2100),
            });
        assert_eq!(response.headers()[header::RETRY_AFTER], "3");
    }

    #[test]
    fn limits_are_per_principal() {
        let (limits, _clock) = fake();
        for _ in 0..10 {
            limits.check_mutation("token:a").unwrap();
        }
        assert!(limits.check_mutation("token:a").is_err());
        for _ in 0..10 {
            assert_eq!(limits.check_mutation("proxy:alice"), Ok(()));
        }
        assert!(limits.check_mutation("proxy:alice").is_err());
        let config = RateLimitConfig {
            mutations_per_minute: 1,
            mutation_burst: 1,
            auth_failures_per_minute: 1,
        };
        let limits = Limits::with_clock(&config, FakeRelativeClock::default()).unwrap();
        assert_eq!(limits.check_mutation("a"), Ok(()));
        assert_eq!(limits.check_mutation("a"), Err(Duration::from_secs(60)));
        assert_eq!(limits.check_mutation("b"), Ok(()));
    }

    #[test]
    fn zero_limits_are_refused() {
        let config = RateLimitConfig {
            mutation_burst: 0,
            ..RateLimitConfig::default()
        };
        let error = Limits::new(&config).err().unwrap().to_string();
        assert!(error.contains("api.rate_limit.mutation_burst"), "{error}");
    }

    /// Authenticates `Authorization: good`, rejects any other value, and counts its calls.
    struct Counting(AtomicUsize);

    #[async_trait::async_trait]
    impl Authenticator for Counting {
        fn name(&self) -> &'static str {
            "counting"
        }

        async fn authenticate(&self, parts: &Parts, _peer: SocketAddr) -> AuthOutcome {
            self.0.fetch_add(1, Ordering::SeqCst);
            match parts.headers.get(header::AUTHORIZATION) {
                Some(value) if value == "good" => AuthOutcome::Authenticated(Principal {
                    subject: "good".into(),
                    kind: PrincipalKind::Token,
                    role: Some(Role::Viewer),
                    permissions: BTreeSet::new(),
                    groups: Vec::new(),
                    session: None,
                }),
                Some(_) => AuthOutcome::Rejected("bad"),
                None => AuthOutcome::NotPresent,
            }
        }
    }

    async fn call(
        app: &axum::Router,
        peer: &str,
        credential: &str,
    ) -> (StatusCode, Option<String>) {
        let mut request = Request::builder()
            .uri("/api/v1/me")
            .header(header::HOST, "localhost")
            .header(header::AUTHORIZATION, credential)
            .body(Body::empty())
            .unwrap();
        let peer: SocketAddr = peer.parse().unwrap();
        request.extensions_mut().insert(ConnectInfo(peer));
        let response = app.clone().oneshot(request).await.unwrap();
        let retry_after = response
            .headers()
            .get(header::RETRY_AFTER)
            .map(|v| v.to_str().unwrap().to_owned());
        (response.status(), retry_after)
    }

    #[tokio::test]
    async fn auth_failures_per_ip_short_circuit() {
        // The limiter on a fake clock.
        let (limits, clock) = fake();
        let peer: IpAddr = "10.1.2.3".parse().unwrap();
        let mapped: IpAddr = "::ffff:10.1.2.3".parse().unwrap();
        for i in 0..10 {
            assert_eq!(limits.auth_blocked(peer), None, "failure {i}");
            assert_eq!(limits.auth_failed(peer), None, "failure {i}");
        }
        // 10 per minute: one more every 6 s.
        assert_eq!(limits.auth_failed(mapped), Some(Duration::from_secs(6)));
        assert_eq!(limits.auth_blocked(peer), Some(Duration::from_secs(6)));
        assert_eq!(limits.auth_blocked(mapped), Some(Duration::from_secs(6)));
        let other: IpAddr = "10.9.9.9".parse().unwrap();
        assert_eq!(limits.auth_blocked(other), None);
        assert_eq!(limits.auth_failed(other), None);
        clock.advance(Duration::from_secs(4));
        assert_eq!(limits.auth_blocked(peer), Some(Duration::from_secs(2)));
        clock.advance(Duration::from_secs(2));
        assert_eq!(limits.auth_blocked(peer), None);
        // One failure has been let back, and only one.
        assert_eq!(limits.auth_failed(peer), None);
        assert_eq!(limits.auth_failed(peer), Some(Duration::from_secs(6)));

        // The shipped router: once the failures are used up, even a good credential gets a 429
        // and the authenticator is not run; other peers are unaffected.
        let counting = Arc::new(Counting(AtomicUsize::new(0)));
        let mut state = ApiState::for_tests();
        state.auth = Arc::new(AuthChain::new(vec![counting.clone()]));
        let app = crate::openapi::router(state);
        assert_eq!(call(&app, "10.1.2.3:1", "good").await.0, StatusCode::OK);
        for i in 0..10 {
            let (status, _) = call(&app, "10.1.2.3:1", "bad").await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "failure {i}");
        }
        let (status, retry_after) = call(&app, "10.1.2.3:2", "bad").await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        let seconds: u64 = retry_after.unwrap().parse().unwrap();
        assert!((1..=6).contains(&seconds), "{seconds}");
        let runs = counting.0.load(Ordering::SeqCst);
        let (status, retry_after) = call(&app, "[::ffff:10.1.2.3]:3", "good").await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert!(retry_after.is_some());
        assert_eq!(counting.0.load(Ordering::SeqCst), runs, "authenticator ran");
        assert_eq!(call(&app, "10.9.9.9:1", "good").await.0, StatusCode::OK);
    }
}
