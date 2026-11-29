//! Auth method `proxy`: identity headers set by a trusted reverse proxy (D8).
//!
//! The headers are believed only when the direct TCP peer, never `X-Forwarded-For`, is inside
//! `trusted_cidrs`. A user header from any other peer is refused, whatever other credentials the
//! request carries: it shows a misrouted deployment, or a forged identity riding along with a
//! valid token.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

use axum::http::HeaderName;
use axum::http::request::Parts;
use ipnet::IpNet;

use super::{AuthOutcome, Authenticator, Permission, Principal, PrincipalKind, Role};
use crate::config::{ApiConfigError, ProxyConfig};

/// Longest user header value, in bytes.
pub const MAX_USER: usize = 256;

/// Longest groups header value, in bytes; a longer one is refused.
pub const MAX_GROUPS_HEADER: usize = 8 * 1024;

/// Most groups kept in [`Principal::groups`].
pub const MAX_GROUPS: usize = 64;

/// Longest group kept in [`Principal::groups`], in bytes.
pub const MAX_GROUP: usize = 256;

/// The peer as the trusted-CIDR check sees it: an IPv4-mapped IPv6 address (`::ffff:10.1.2.3`,
/// how a dual-stack listener reports an IPv4 peer) becomes the IPv4 address.
pub fn normalize_peer(ip: IpAddr) -> IpAddr {
    ip.to_canonical()
}

/// What `groups` grant: the highest of their `group_roles` roles (`None` when no group maps to
/// one) and the union of their `group_permissions`. Shared by the proxy and OIDC sessions, so one
/// mapping serves both (D12).
pub fn grants<S: AsRef<str>>(
    groups: &[S],
    group_roles: &BTreeMap<String, Role>,
    group_permissions: &BTreeMap<String, Vec<Permission>>,
) -> (Option<Role>, BTreeSet<Permission>) {
    let role = groups
        .iter()
        .filter_map(|group| group_roles.get(group.as_ref()))
        .max()
        .copied();
    let permissions = groups
        .iter()
        .filter_map(|group| group_permissions.get(group.as_ref()))
        .flatten()
        .copied()
        .collect();
    (role, permissions)
}

/// The `proxy` auth method.
#[derive(Debug)]
pub struct ProxyAuthenticator {
    trusted_cidrs: Vec<IpNet>,
    user_header: HeaderName,
    groups_header: Option<HeaderName>,
    groups_separator: String,
    group_roles: BTreeMap<String, Role>,
    group_permissions: BTreeMap<String, Vec<Permission>>,
}

impl ProxyAuthenticator {
    /// Validates `config` (see [`ProxyConfig::validate`]). A group grants its `group_roles` role
    /// and its `group_permissions`; other groups grant nothing.
    pub fn new(
        config: &ProxyConfig,
        group_roles: &BTreeMap<String, Role>,
        group_permissions: &BTreeMap<String, Vec<Permission>>,
    ) -> Result<Self, ApiConfigError> {
        config.validate()?;
        Ok(Self {
            trusted_cidrs: config.trusted_cidrs.clone(),
            user_header: config.user_header.clone(),
            groups_header: config.groups_header.clone(),
            groups_separator: config.groups_separator.clone(),
            group_roles: group_roles.clone(),
            group_permissions: group_permissions.clone(),
        })
    }

    fn is_trusted(&self, peer: SocketAddr) -> bool {
        let ip = normalize_peer(peer.ip());
        self.trusted_cidrs.iter().any(|net| net.contains(&ip))
    }

    /// Whether `parts` carries a user header that `peer` may not send.
    fn untrusted_user(&self, parts: &Parts, peer: SocketAddr) -> bool {
        parts.headers.contains_key(&self.user_header) && !self.is_trusted(peer)
    }

    fn user<'a>(&self, parts: &'a Parts) -> Result<&'a str, &'static str> {
        let mut values = parts.headers.get_all(&self.user_header).iter();
        let (Some(value), None) = (values.next(), values.next()) else {
            return Err("more than one user header");
        };
        if value.len() > MAX_USER {
            return Err("oversized user header");
        }
        let user = std::str::from_utf8(value.as_bytes())
            .map_err(|_| "user header is not utf-8")?
            .trim();
        if user.is_empty() {
            return Err("empty user header");
        }
        Ok(user)
    }

    /// The groups, trimmed, without empty ones, in header order.
    fn groups<'a>(&self, parts: &'a Parts) -> Result<Vec<&'a str>, &'static str> {
        let Some(name) = &self.groups_header else {
            return Ok(Vec::new());
        };
        let mut values = parts.headers.get_all(name).iter();
        let value = match (values.next(), values.next()) {
            (None, _) => return Ok(Vec::new()),
            (Some(value), None) => value,
            (Some(_), Some(_)) => return Err("more than one groups header"),
        };
        if value.len() > MAX_GROUPS_HEADER {
            return Err("oversized groups header");
        }
        let text =
            std::str::from_utf8(value.as_bytes()).map_err(|_| "groups header is not utf-8")?;
        Ok(text
            .split(self.groups_separator.as_str())
            .map(str::trim)
            .filter(|group| !group.is_empty())
            .collect())
    }

    fn principal(&self, user: &str, groups: &[&str]) -> Principal {
        let (role, permissions) = grants(groups, &self.group_roles, &self.group_permissions);
        let mut kept: Vec<String> = Vec::new();
        for group in groups {
            if kept.len() == MAX_GROUPS {
                break;
            }
            if group.len() <= MAX_GROUP && !kept.iter().any(|k| k == group) {
                kept.push((*group).to_owned());
            }
        }
        Principal {
            subject: format!("proxy:{user}"),
            kind: PrincipalKind::Proxy,
            role,
            permissions,
            groups: kept,
            session: None,
        }
    }
}

#[async_trait::async_trait]
impl Authenticator for ProxyAuthenticator {
    fn name(&self) -> &'static str {
        "proxy"
    }

    fn veto(&self, parts: &Parts, peer: SocketAddr) -> Option<&'static str> {
        self.untrusted_user(parts, peer)
            .then_some("untrusted proxy peer")
    }

    async fn authenticate(&self, parts: &Parts, peer: SocketAddr) -> AuthOutcome {
        if !parts.headers.contains_key(&self.user_header) {
            return AuthOutcome::NotPresent;
        }
        if self.untrusted_user(parts, peer) {
            return AuthOutcome::Rejected("untrusted proxy peer");
        }
        let user = match self.user(parts) {
            Ok(user) => user,
            Err(reason) => return AuthOutcome::Rejected(reason),
        };
        match self.groups(parts) {
            Ok(groups) => AuthOutcome::Authenticated(self.principal(user, &groups)),
            Err(reason) => AuthOutcome::Rejected(reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ApiConfig;

    const TRUSTED: &str = "10.1.2.3:4000";
    const UNTRUSTED: &str = "8.8.8.8:4000";

    fn proxy_config(yaml: &str) -> ProxyConfig {
        serde_saphyr::from_str(yaml).unwrap()
    }

    fn with_config(yaml: &str) -> ProxyAuthenticator {
        let group_roles = BTreeMap::from([
            ("walle-viewers".to_owned(), Role::Viewer),
            ("walle-operators".to_owned(), Role::Operator),
            ("walle-admins".to_owned(), Role::Admin),
        ]);
        let group_permissions =
            BTreeMap::from([("walle-data".to_owned(), vec![Permission::DataRead])]);
        ProxyAuthenticator::new(&proxy_config(yaml), &group_roles, &group_permissions).unwrap()
    }

    fn default_authenticator() -> ProxyAuthenticator {
        with_config("trusted_cidrs: [\"10.0.0.0/8\", \"fd00::/8\"]")
    }

    fn parts(headers: &[(&str, &[u8])]) -> Parts {
        let mut request = axum::http::Request::builder();
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        request.body(()).unwrap().into_parts().0
    }

    async fn auth(
        authenticator: &ProxyAuthenticator,
        peer: &str,
        headers: &[(&str, &[u8])],
    ) -> AuthOutcome {
        authenticator
            .authenticate(&parts(headers), peer.parse().unwrap())
            .await
    }

    fn authenticated(outcome: AuthOutcome) -> Principal {
        match outcome {
            AuthOutcome::Authenticated(principal) => principal,
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn trusted_peer_with_user_is_authenticated() {
        let authenticator = default_authenticator();
        let principal =
            authenticated(auth(&authenticator, TRUSTED, &[("x-forwarded-user", b"alice")]).await);
        assert_eq!(principal.subject, "proxy:alice");
        assert_eq!(principal.kind, PrincipalKind::Proxy);
        assert_eq!(principal.role, None);
        assert!(principal.permissions.is_empty());
        assert!(principal.groups.is_empty());
        assert_eq!(authenticator.name(), "proxy");
    }

    #[tokio::test]
    async fn untrusted_peer_with_user_header_is_rejected() {
        let authenticator = default_authenticator();
        let headers: &[(&str, &[u8])] = &[
            ("x-forwarded-user", b"alice"),
            ("x-forwarded-groups", b"walle-admins"),
        ];
        assert_eq!(
            auth(&authenticator, UNTRUSTED, headers).await,
            AuthOutcome::Rejected("untrusted proxy peer")
        );
        let peer = UNTRUSTED.parse().unwrap();
        assert_eq!(
            authenticator.veto(&parts(headers), peer),
            Some("untrusted proxy peer")
        );
        // Without the user header there is nothing to refuse.
        assert_eq!(authenticator.veto(&parts(&headers[1..]), peer), None);
        assert_eq!(
            authenticator.veto(&parts(headers), TRUSTED.parse().unwrap()),
            None
        );
    }

    #[tokio::test]
    async fn trusted_peer_without_user_is_not_present() {
        let authenticator = default_authenticator();
        assert_eq!(
            auth(&authenticator, TRUSTED, &[]).await,
            AuthOutcome::NotPresent
        );
        assert_eq!(
            auth(
                &authenticator,
                TRUSTED,
                &[("x-forwarded-groups", b"walle-admins")]
            )
            .await,
            AuthOutcome::NotPresent
        );
        assert_eq!(
            auth(&authenticator, UNTRUSTED, &[]).await,
            AuthOutcome::NotPresent
        );
    }

    #[tokio::test]
    async fn groups_map_to_highest_role() {
        let authenticator = default_authenticator();
        let principal = authenticated(
            auth(
                &authenticator,
                TRUSTED,
                &[
                    ("x-forwarded-user", b"alice"),
                    ("x-forwarded-groups", b"walle-viewers,walle-admins"),
                ],
            )
            .await,
        );
        assert_eq!(principal.role, Some(Role::Admin));
        assert_eq!(principal.groups, ["walle-viewers", "walle-admins"]);
        assert!(principal.permissions.is_empty());

        // Trimmed, empty ones dropped, any separator.
        let authenticator = with_config(
            "{ trusted_cidrs: [\"10.0.0.0/8\"], groups_header: X-Remote-Groups, \
             groups_separator: \";\" }",
        );
        let principal = authenticated(
            auth(
                &authenticator,
                TRUSTED,
                &[
                    ("x-forwarded-user", b"alice"),
                    ("x-remote-groups", b" walle-operators ;; walle-viewers ; "),
                ],
            )
            .await,
        );
        assert_eq!(principal.role, Some(Role::Operator));
        assert_eq!(principal.groups, ["walle-operators", "walle-viewers"]);
    }

    #[tokio::test]
    async fn groups_map_permissions() {
        let authenticator = default_authenticator();
        let principal = authenticated(
            auth(
                &authenticator,
                TRUSTED,
                &[
                    ("x-forwarded-user", b"alice"),
                    ("x-forwarded-groups", b"walle-data,walle-viewers"),
                ],
            )
            .await,
        );
        assert_eq!(principal.role, Some(Role::Viewer));
        assert_eq!(
            principal.permissions,
            BTreeSet::from([Permission::DataRead])
        );
    }

    #[tokio::test]
    async fn unmapped_groups_have_no_role() {
        let authenticator = default_authenticator();
        let principal = authenticated(
            auth(
                &authenticator,
                TRUSTED,
                &[
                    ("x-forwarded-user", b"bob"),
                    ("x-forwarded-groups", b"staff,everyone"),
                ],
            )
            .await,
        );
        assert_eq!(principal.role, None);
        assert!(principal.permissions.is_empty());
        assert_eq!(principal.groups, ["staff", "everyone"]);
    }

    #[tokio::test]
    async fn ipv4_mapped_peer_matches_v4_cidr() {
        let authenticator = with_config("trusted_cidrs: [\"10.0.0.0/8\"]");
        let user: &[(&str, &[u8])] = &[("x-forwarded-user", b"alice")];
        assert_eq!(
            normalize_peer("::ffff:10.1.2.3".parse().unwrap()),
            "10.1.2.3".parse::<IpAddr>().unwrap()
        );
        authenticated(auth(&authenticator, "[::ffff:10.1.2.3]:4000", user).await);
        assert_eq!(
            auth(&authenticator, "[::ffff:8.8.8.8]:4000", user).await,
            AuthOutcome::Rejected("untrusted proxy peer")
        );
        assert_eq!(
            auth(&authenticator, "8.8.8.8:4000", user).await,
            AuthOutcome::Rejected("untrusted proxy peer")
        );
    }

    #[tokio::test]
    async fn ipv6_cidr() {
        let authenticator = default_authenticator();
        let user: &[(&str, &[u8])] = &[("x-forwarded-user", b"alice")];
        authenticated(auth(&authenticator, "[fd12:3456::1]:4000", user).await);
        assert_eq!(
            auth(&authenticator, "[fe80::1]:4000", user).await,
            AuthOutcome::Rejected("untrusted proxy peer")
        );
        assert_eq!(
            auth(&authenticator, "[2001:db8::1]:4000", user).await,
            AuthOutcome::Rejected("untrusted proxy peer")
        );
    }

    #[tokio::test]
    async fn oversized_or_non_utf8_user_header_is_rejected() {
        let authenticator = default_authenticator();
        let longest = "a".repeat(MAX_USER);
        let principal = authenticated(
            auth(
                &authenticator,
                TRUSTED,
                &[("x-forwarded-user", longest.as_bytes())],
            )
            .await,
        );
        assert_eq!(principal.subject, format!("proxy:{longest}"));

        let too_long = "a".repeat(MAX_USER + 1);
        assert_eq!(
            auth(
                &authenticator,
                TRUSTED,
                &[("x-forwarded-user", too_long.as_bytes())]
            )
            .await,
            AuthOutcome::Rejected("oversized user header")
        );
        assert_eq!(
            auth(
                &authenticator,
                TRUSTED,
                &[("x-forwarded-user", b"al\xffce")]
            )
            .await,
            AuthOutcome::Rejected("user header is not utf-8")
        );
        assert_eq!(
            auth(&authenticator, TRUSTED, &[("x-forwarded-user", b"  ")]).await,
            AuthOutcome::Rejected("empty user header")
        );
        assert_eq!(
            auth(
                &authenticator,
                TRUSTED,
                &[
                    ("x-forwarded-user", b"alice"),
                    ("x-forwarded-user", b"admin")
                ]
            )
            .await,
            AuthOutcome::Rejected("more than one user header")
        );
        // A non-ASCII UTF-8 user is fine.
        let principal = authenticated(
            auth(
                &authenticator,
                TRUSTED,
                &[("x-forwarded-user", "zoë".as_bytes())],
            )
            .await,
        );
        assert_eq!(principal.subject, "proxy:zoë");
    }

    #[tokio::test]
    async fn groups_header_is_bounded() {
        let authenticator = default_authenticator();
        let user = ("x-forwarded-user", b"alice".as_slice());
        let groups = |value: &str| -> Vec<String> { value.split(',').map(str::to_owned).collect() };

        // At most 64 kept, each at most 256 bytes, no duplicates; all of them still map.
        let mut many: Vec<String> = (0..100).map(|i| format!("g{i}")).collect();
        many.insert(0, "x".repeat(MAX_GROUP + 1));
        many.insert(1, "g0".into());
        many.push("walle-admins".into());
        let value = many.join(",");
        let principal = authenticated(
            auth(
                &authenticator,
                TRUSTED,
                &[user, ("x-forwarded-groups", value.as_bytes())],
            )
            .await,
        );
        assert_eq!(principal.groups.len(), MAX_GROUPS);
        assert_eq!(principal.groups[..2], groups("g0,g1"));
        assert_eq!(principal.groups[MAX_GROUPS - 1], "g63");
        assert_eq!(principal.role, Some(Role::Admin));

        let oversized = "g,".repeat(MAX_GROUPS_HEADER / 2 + 1);
        assert_eq!(
            auth(
                &authenticator,
                TRUSTED,
                &[user, ("x-forwarded-groups", oversized.as_bytes())]
            )
            .await,
            AuthOutcome::Rejected("oversized groups header")
        );
        assert_eq!(
            auth(
                &authenticator,
                TRUSTED,
                &[user, ("x-forwarded-groups", b"\xff")]
            )
            .await,
            AuthOutcome::Rejected("groups header is not utf-8")
        );
        assert_eq!(
            auth(
                &authenticator,
                TRUSTED,
                &[
                    user,
                    ("x-forwarded-groups", b"a"),
                    ("x-forwarded-groups", b"b")
                ]
            )
            .await,
            AuthOutcome::Rejected("more than one groups header")
        );

        // With groups off, the header is ignored.
        let authenticator = with_config("{ trusted_cidrs: [\"10.0.0.0/8\"], groups_header: null }");
        let principal = authenticated(
            auth(
                &authenticator,
                TRUSTED,
                &[user, ("x-forwarded-groups", b"walle-admins")],
            )
            .await,
        );
        assert_eq!(principal.role, None);
        assert!(principal.groups.is_empty());
    }

    #[tokio::test]
    async fn custom_user_header() {
        let authenticator =
            with_config("{ trusted_cidrs: [\"10.0.0.0/8\"], user_header: X-Remote-User }");
        let principal =
            authenticated(auth(&authenticator, TRUSTED, &[("x-remote-user", b"alice")]).await);
        assert_eq!(principal.subject, "proxy:alice");
        assert_eq!(
            auth(&authenticator, TRUSTED, &[("x-forwarded-user", b"alice")]).await,
            AuthOutcome::NotPresent
        );
    }

    fn api_error(yaml: &str) -> String {
        serde_saphyr::from_str::<ApiConfig>(yaml)
            .map_err(|e| e.to_string())
            .and_then(|config| config.validate().map_err(|e| e.to_string()))
            .unwrap_err()
    }

    #[test]
    fn catch_all_cidr_needs_explicit_opt_in() {
        let none = BTreeMap::new();
        for any in ["0.0.0.0/0", "::/0", "10.0.0.0/0"] {
            let yaml = format!("trusted_cidrs: [\"10.0.0.0/8\", \"{any}\"]");
            let error = ProxyAuthenticator::new(&proxy_config(&yaml), &none, &BTreeMap::new())
                .unwrap_err()
                .to_string();
            assert!(error.contains("allow_any_peer"), "{any}: {error}");
            assert!(error.contains("trusted_cidrs"), "{any}: {error}");

            let error = api_error(&format!(
                "listen: \"0.0.0.0:8464\"\nauth: {{ methods: [proxy], proxy: {{ {yaml} }} }}"
            ));
            assert!(error.contains("allow_any_peer"), "{any}: {error}");

            let yaml = format!("{{ {yaml}, allow_any_peer: true }}");
            let authenticator =
                ProxyAuthenticator::new(&proxy_config(&yaml), &none, &BTreeMap::new()).unwrap();
            let stranger = if any.contains(':') {
                "[2001:db8::1]:1"
            } else {
                UNTRUSTED
            };
            assert!(authenticator.is_trusted(stranger.parse().unwrap()), "{any}");
        }
        // Not an opt-out from listing the proxy.
        let error = ProxyAuthenticator::new(
            &proxy_config("{ trusted_cidrs: [], allow_any_peer: true }"),
            &none,
            &BTreeMap::new(),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("trusted_cidrs"), "{error}");
    }
}
