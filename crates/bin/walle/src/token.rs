//! `walle token create`: a new API token and the config entry that accepts it. Needs no config.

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
