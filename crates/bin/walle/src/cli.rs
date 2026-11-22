//! Command-line interface.

use std::collections::BTreeSet;
use std::path::PathBuf;

/// What a walle process does. One binary, any combination of roles.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Role {
    /// Every role below in one process.
    All,
    /// Management API.
    Api,
    /// Web console.
    Ui,
    /// Postgres reader (one active per slot).
    Reader,
    /// Filter / transform / deliver.
    Worker,
    /// Table backfills.
    Backfiller,
}

impl Role {
    const CONCRETE: [Role; 5] = [
        Role::Api,
        Role::Ui,
        Role::Reader,
        Role::Worker,
        Role::Backfiller,
    ];
}

#[derive(clap::Parser, Debug)]
#[command(name = "walle", version, about = "Scalable change data capture")]
pub struct Cli {
    /// Comma-separated roles to run.
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "all",
        required = false
    )]
    pub roles: Vec<Role>,

    /// Path to the YAML config file.
    #[arg(long, default_value = "walle.yaml")]
    pub config: PathBuf,

    /// Log filter (tracing EnvFilter syntax).
    #[arg(long, env = "WALLE_LOG", default_value = "info")]
    pub log: String,
}

impl Cli {
    /// Roles to run, with `all` expanded and duplicates removed. Never contains `Role::All`.
    pub fn effective_roles(&self) -> BTreeSet<Role> {
        if self.roles.contains(&Role::All) {
            Role::CONCRETE.into_iter().collect()
        } else {
            self.roles.iter().copied().collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn roles(args: &[&str]) -> Vec<Role> {
        let cli =
            Cli::try_parse_from(std::iter::once("walle").chain(args.iter().copied())).unwrap();
        cli.effective_roles().into_iter().collect()
    }

    const ALL: [Role; 5] = [
        Role::Api,
        Role::Ui,
        Role::Reader,
        Role::Worker,
        Role::Backfiller,
    ];

    #[test]
    fn default_is_all_roles() {
        assert_eq!(roles(&[]), ALL);
    }

    #[test]
    fn all_with_others_expands() {
        assert_eq!(roles(&["--roles=all,worker"]), ALL);
    }

    #[test]
    fn subset() {
        assert_eq!(roles(&["--roles=api,ui"]), [Role::Api, Role::Ui]);
    }

    #[test]
    fn duplicates_collapse() {
        assert_eq!(roles(&["--roles=worker,worker"]), [Role::Worker]);
    }

    #[test]
    fn unknown_role_errors() {
        let err = Cli::try_parse_from(["walle", "--roles=reader,nope"]).unwrap_err();
        assert!(err.to_string().contains("nope"), "{err}");
    }

    #[test]
    fn empty_roles_errors() {
        assert!(Cli::try_parse_from(["walle", "--roles="]).is_err());
    }

    #[test]
    fn config_defaults_to_walle_yaml() {
        let cli = Cli::try_parse_from(["walle"]).unwrap();
        assert_eq!(cli.config, std::path::PathBuf::from("walle.yaml"));
    }
}
