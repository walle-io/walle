//! Auth method `none`: every caller is an admin with `data:read`. Config validation accepts it
//! only on a loopback listener, and the request guard only for a loopback `Host`.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use axum::http::request::Parts;

use super::{AuthOutcome, Authenticator, Permission, Principal, PrincipalKind, Role};

#[derive(Debug, Clone, Copy, Default)]
pub struct NoneAuthenticator;

impl NoneAuthenticator {
    /// The principal of every request.
    pub fn principal() -> Principal {
        Principal {
            subject: "anonymous".into(),
            kind: PrincipalKind::Anonymous,
            role: Some(Role::Admin),
            permissions: BTreeSet::from([Permission::DataRead]),
            groups: Vec::new(),
            session: None,
        }
    }
}

#[async_trait::async_trait]
impl Authenticator for NoneAuthenticator {
    fn name(&self) -> &'static str {
        "none"
    }

    async fn authenticate(&self, _parts: &Parts, _peer: SocketAddr) -> AuthOutcome {
        AuthOutcome::Authenticated(Self::principal())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn none_grants_admin_and_data_read() {
        let (parts, ()) = axum::http::Request::new(()).into_parts();
        let outcome = NoneAuthenticator
            .authenticate(&parts, "127.0.0.1:1".parse().unwrap())
            .await;
        let AuthOutcome::Authenticated(principal) = outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(principal.subject, "anonymous");
        assert_eq!(principal.kind, PrincipalKind::Anonymous);
        assert_eq!(principal.role, Some(Role::Admin));
        assert_eq!(
            principal.permissions,
            BTreeSet::from([Permission::DataRead])
        );
        assert!(principal.groups.is_empty());
        assert_eq!(NoneAuthenticator.name(), "none");
    }
}
