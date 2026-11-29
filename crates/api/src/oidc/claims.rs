//! Who signed in, from the verified ID token's claims and, when it was read, the userinfo
//! response (D12).

use serde::{Deserialize, Serialize};

use super::IdTokenClaims;
use crate::config::OidcConfig;

/// The claims of an ID token or a userinfo response beyond the standard ones (groups, say), kept
/// as they came.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ExtraClaims {
    #[serde(flatten)]
    pub claims: serde_json::Map<String, serde_json::Value>,
}

impl openidconnect::AdditionalClaims for ExtraClaims {}

/// A signed-in user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    /// Shown in the UI and used as the audit actor: `username_claim`, else `preferred_username`,
    /// else `sub`.
    pub username: String,
    /// From `groups_claim`, an array of strings or one string; empty without the claim.
    pub groups: Vec<String>,
    pub iss: String,
    pub sub: String,
}

/// `claims` as one JSON object, standard and extra claims alike.
fn as_object(claims: &IdTokenClaims) -> serde_json::Map<String, serde_json::Value> {
    match serde_json::to_value(claims) {
        Ok(serde_json::Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    }
}

/// Whether the ID token carries `cfg.groups_claim`.
pub fn has_groups(claims: &IdTokenClaims, cfg: &OidcConfig) -> bool {
    as_object(claims).contains_key(&cfg.groups_claim)
}

/// The groups in `value`: an array's strings, or one string.
fn groups(value: &serde_json::Value) -> Vec<String> {
    match value {
        serde_json::Value::String(group) => vec![group.clone()],
        serde_json::Value::Array(items) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_owned))
            .collect(),
        _ => Vec::new(),
    }
}

/// A non-empty string claim `name` of `object`.
fn string<'a>(object: Option<&'a serde_json::Value>, name: &str) -> Option<&'a str> {
    object?
        .get(name)?
        .as_str()
        .filter(|value| !value.trim().is_empty())
}

/// The user `claims` (and `userinfo`, which wins where both have a claim) describe under `cfg`.
pub fn extract(
    claims: &IdTokenClaims,
    userinfo: Option<&serde_json::Value>,
    cfg: &OidcConfig,
) -> Identity {
    let token = serde_json::Value::Object(as_object(claims));
    let sources = [userinfo, Some(&token)];
    let claim = |name: &str| sources.iter().find_map(|source| string(*source, name));
    let sub = claims.subject().as_str().to_owned();
    let username = claim(&cfg.username_claim)
        .or_else(|| claim("preferred_username"))
        .unwrap_or(&sub)
        .to_owned();
    let groups = sources
        .iter()
        .find_map(|source| source.and_then(|s| s.get(&cfg.groups_claim)))
        .map(groups)
        .unwrap_or_default();
    Identity {
        username,
        groups,
        iss: claims.issuer().as_str().to_owned(),
        sub,
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, Utc};
    use openidconnect::core::CoreGenderClaim;
    use openidconnect::{
        Audience, EndUserEmail, EndUserUsername, IssuerUrl, StandardClaims, SubjectIdentifier,
    };

    use super::*;

    fn cfg() -> OidcConfig {
        serde_saphyr::from_str(
            "{ issuer: \"https://idp.example\", client_id: walle, redirect_url: \
             \"https://walle.example/auth/callback\" }",
        )
        .unwrap()
    }

    fn claims(
        email: Option<&str>,
        preferred: Option<&str>,
        extra: serde_json::Value,
    ) -> IdTokenClaims {
        let mut standard =
            StandardClaims::<CoreGenderClaim>::new(SubjectIdentifier::new("user-sub-1".into()));
        if let Some(email) = email {
            standard = standard.set_email(Some(EndUserEmail::new(email.into())));
        }
        if let Some(preferred) = preferred {
            standard =
                standard.set_preferred_username(Some(EndUserUsername::new(preferred.into())));
        }
        let extra = match extra {
            serde_json::Value::Object(claims) => ExtraClaims { claims },
            _ => ExtraClaims::default(),
        };
        IdTokenClaims::new(
            IssuerUrl::new("https://idp.example".into()).unwrap(),
            vec![Audience::new("walle".into())],
            Utc::now() + Duration::minutes(5),
            Utc::now(),
            standard,
            extra,
        )
    }

    #[test]
    fn claims_groups_from_array_or_string() {
        let cfg = cfg();
        let array = claims(
            Some("a@x.example"),
            None,
            serde_json::json!({ "groups": ["walle-ops", 7, "walle-view"] }),
        );
        let identity = extract(&array, None, &cfg);
        assert_eq!(identity.groups, ["walle-ops", "walle-view"]);
        assert_eq!(identity.iss, "https://idp.example");
        assert_eq!(identity.sub, "user-sub-1");
        assert!(has_groups(&array, &cfg));

        let one = claims(None, None, serde_json::json!({ "groups": "walle-ops" }));
        assert_eq!(extract(&one, None, &cfg).groups, ["walle-ops"]);

        let none = claims(None, None, serde_json::json!({}));
        assert!(extract(&none, None, &cfg).groups.is_empty());
        assert!(!has_groups(&none, &cfg));

        // Userinfo wins, and another claim name can be configured.
        let userinfo = serde_json::json!({ "groups": ["from-userinfo"] });
        assert_eq!(
            extract(&array, Some(&userinfo), &cfg).groups,
            ["from-userinfo"]
        );
        let cfg = OidcConfig {
            groups_claim: "roles".into(),
            ..cfg
        };
        let roles = claims(None, None, serde_json::json!({ "roles": ["r1"] }));
        assert_eq!(extract(&roles, None, &cfg).groups, ["r1"]);
        assert!(extract(&array, None, &cfg).groups.is_empty());
    }

    #[test]
    fn username_falls_back_to_preferred_username_then_sub() {
        let cfg = cfg();
        let full = claims(
            Some("alice@x.example"),
            Some("alice"),
            serde_json::json!({}),
        );
        assert_eq!(extract(&full, None, &cfg).username, "alice@x.example");
        let preferred = claims(None, Some("alice"), serde_json::json!({}));
        assert_eq!(extract(&preferred, None, &cfg).username, "alice");
        let bare = claims(None, None, serde_json::json!({}));
        assert_eq!(extract(&bare, None, &cfg).username, "user-sub-1");
        // An empty claim does not count.
        let empty = claims(Some(" "), None, serde_json::json!({}));
        assert_eq!(extract(&empty, None, &cfg).username, "user-sub-1");
        // The configured claim, from userinfo when the ID token lacks it.
        let cfg = OidcConfig {
            username_claim: "upn".into(),
            ..cfg
        };
        let userinfo = serde_json::json!({ "upn": "alice@corp" });
        assert_eq!(extract(&bare, Some(&userinfo), &cfg).username, "alice@corp");
        let upn = claims(None, None, serde_json::json!({ "upn": "token-upn" }));
        assert_eq!(extract(&upn, None, &cfg).username, "token-upn");
    }
}
