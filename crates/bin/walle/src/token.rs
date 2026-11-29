//! `walle token create`: a new API token and the config entry that accepts it; `walle
//! session-key`: a new session key. Neither needs a config.

use std::io::Write;

use walle_api::auth::tokens::{self, TokenError};
use walle_api::auth::{Permission, Role};

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct TokenArgs {
    #[command(subcommand)]
    pub action: TokenAction,
}

#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum TokenAction {
    /// Print a new token (once) and its `api.auth.tokens` entry, which holds only its hash.
    Create {
        /// The token's id: `[a-z0-9][a-z0-9-]{0,62}`, unique in `api.auth.tokens`.
        #[arg(long)]
        id: String,
        /// The role the token grants.
        #[arg(long, value_enum, default_value = "viewer")]
        role: RoleArg,
        /// Also grant `data:read` (row data: DLQ payloads and the live tail).
        #[arg(long)]
        data_read: bool,
    },
}

/// `--role`.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleArg {
    Viewer,
    Operator,
    Admin,
}

impl From<RoleArg> for Role {
    fn from(role: RoleArg) -> Self {
        match role {
            RoleArg::Viewer => Role::Viewer,
            RoleArg::Operator => Role::Operator,
            RoleArg::Admin => Role::Admin,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TokenCommandError {
    #[error(transparent)]
    Token(#[from] TokenError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// `walle session-key`: writes the bare key (base64 of 64 random bytes) to `out`, so
/// `WALLE_API_SESSION_KEY=$(walle session-key)` works, and how to use it to `guidance`.
pub fn run_session_key(
    out: &mut impl Write,
    guidance: &mut impl Write,
) -> Result<(), TokenCommandError> {
    let key = walle_api::config::SessionKey::generate().map_err(|_| TokenError::Random)?;
    writeln!(out, "{key}")?;
    writeln!(
        guidance,
        "# a new api.session.key: pass it through the environment, for example\n\
         #   export WALLE_API_SESSION_KEY=$(walle session-key)\n\
         # with `key: \"${{WALLE_API_SESSION_KEY}}\"` under api.session; every instance behind one URL \
         needs the same key"
    )?;
    Ok(())
}

/// Runs `action`, writing the token and its config entry to `out`.
pub fn run_token(action: &TokenAction, out: &mut impl Write) -> Result<(), TokenCommandError> {
    let TokenAction::Create {
        id,
        role,
        data_read,
    } = action;
    let (token, hash) = tokens::generate(id)?;
    let role = Role::from(*role);
    let permissions = match data_read {
        true => vec![Permission::DataRead],
        false => Vec::new(),
    };
    let permissions = permissions
        .iter()
        .map(|p| format!("\"{p}\""))
        .collect::<Vec<_>>()
        .join(", ");
    writeln!(out, "token: {token}")?;
    writeln!(out, "(shown once; store it in your secret manager)")?;
    writeln!(out, "config:")?;
    writeln!(
        out,
        "  - {{ id: \"{id}\", hash: \"{hash}\", role: {role}, permissions: [{permissions}] }}"
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use walle_api::auth::tokens::TokenAuthenticator;
    use walle_api::auth::{AuthOutcome, Authenticator as _};
    use walle_api::config::TokenConfig;

    fn create(id: &str, role: RoleArg, data_read: bool) -> Result<String, TokenCommandError> {
        let mut out = Vec::new();
        run_token(
            &TokenAction::Create {
                id: id.into(),
                role,
                data_read,
            },
            &mut out,
        )?;
        Ok(String::from_utf8(out).unwrap())
    }

    #[tokio::test]
    async fn create_prints_token_and_matching_hash() {
        // `null`, `true` and `1` would load as other types if the id were not quoted.
        for (id, role, data_read, expected_role, expected_permissions) in [
            ("ci-bot", RoleArg::Viewer, false, Role::Viewer, vec![]),
            ("null", RoleArg::Viewer, false, Role::Viewer, vec![]),
            ("true", RoleArg::Viewer, false, Role::Viewer, vec![]),
            ("1", RoleArg::Viewer, false, Role::Viewer, vec![]),
            (
                "ci-bot",
                RoleArg::Admin,
                true,
                Role::Admin,
                vec![Permission::DataRead],
            ),
        ] {
            let output = create(id, role, data_read).unwrap();
            let lines: Vec<&str> = output.lines().collect();
            assert_eq!(lines.len(), 4, "{output}");
            let token = lines[0].strip_prefix("token: ").unwrap();
            assert!(token.starts_with(&format!("walle.{id}.")), "{token}");
            assert_eq!(lines[1], "(shown once; store it in your secret manager)");
            assert_eq!(lines[2], "config:");
            let entry = lines[3].strip_prefix("  - ").unwrap();
            let config: TokenConfig = serde_saphyr::from_str(entry).unwrap();
            assert_eq!(config.id, id);
            assert_eq!(config.role, expected_role);
            assert_eq!(config.permissions, expected_permissions);
            assert!(!output[output.find("config:").unwrap()..].contains(token));

            let authenticator = TokenAuthenticator::new(&[config]).unwrap();
            let request = axum::http::Request::builder()
                .header("authorization", format!("Bearer {token}"))
                .body(())
                .unwrap();
            let outcome = authenticator
                .authenticate(&request.into_parts().0, "127.0.0.1:1".parse().unwrap())
                .await;
            let AuthOutcome::Authenticated(principal) = outcome else {
                panic!("{outcome:?}");
            };
            assert_eq!(principal.subject, format!("token:{id}"));
            assert_eq!(principal.role, Some(expected_role));
        }
    }

    #[test]
    fn session_key_prints_a_64_byte_key_that_loads() {
        let (mut out, mut guidance) = (Vec::new(), Vec::new());
        run_session_key(&mut out, &mut guidance).unwrap();
        let out = String::from_utf8(out).unwrap();
        // Only the key on stdout, so `$(walle session-key)` is the key.
        let key = out.strip_suffix('\n').unwrap();
        assert!(!key.contains(char::is_whitespace), "{out:?}");
        let config: walle_api::config::ApiConfig =
            serde_saphyr::from_str(&format!("session: {{ key: \"{key}\" }}")).unwrap();
        assert_eq!(config.session.unwrap().key.as_bytes().len(), 64);
        let guidance = String::from_utf8(guidance).unwrap();
        assert!(guidance.contains("WALLE_API_SESSION_KEY"), "{guidance}");
        assert!(!guidance.contains(key), "{guidance}");
        let mut again = Vec::new();
        run_session_key(&mut again, &mut Vec::new()).unwrap();
        assert_ne!(String::from_utf8(again).unwrap(), out);
    }

    #[test]
    fn create_rejects_bad_id() {
        for id in ["", "Bot", "-bot", "a.b", "a b"] {
            let error = create(id, RoleArg::Viewer, false).unwrap_err();
            assert!(
                matches!(error, TokenCommandError::Token(TokenError::InvalidId(_))),
                "{id:?}: {error}"
            );
            assert!(error.to_string().contains("must match"), "{error}");
        }
    }
}
