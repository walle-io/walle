//! Command-line interface.

use std::collections::BTreeSet;
use std::path::PathBuf;

use crate::backfill::BackfillArgs;
use crate::cluster_cmd::ClusterArgs;
use crate::dev_cmd::DevArgs;
use crate::dlq::DlqArgs;
use crate::health::HealthArgs;
use crate::log_cmd::LogArgs;
use crate::replay_cmd::ReplayArgs;
use crate::schemas::SchemasArgs;
use crate::token::TokenArgs;
use crate::types_cmd::TypesArgs;

/// What a walle process does. One binary, any combination of roles.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Role {
    /// Every role below in one process.
    All,
    /// Management API (served when the config has an `api` section).
    Api,
    /// Web console.
    Ui,
    /// Postgres reader (one active per slot; in `cluster.mode: distributed` one process leads
    /// each source and the others stand by).
    Reader,
    /// Filter / transform / deliver.
    Worker,
    /// Table backfills. Part of the reader for now: the process leading a source runs its
    /// backfills, so this role adds nothing on its own.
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

/// How log lines are written.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogFormat {
    /// Human-readable lines.
    Text,
    /// One JSON object per line.
    Json,
}

#[derive(clap::Parser, Debug)]
#[command(
    name = "walle",
    version,
    about = "Postgres change data capture to webhooks, queues and streams"
)]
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
    #[arg(
        long,
        global = true,
        env = "WALLE_CONFIG",
        default_value = "walle.yaml"
    )]
    pub config: PathBuf,

    /// Log filter (tracing EnvFilter syntax).
    #[arg(long, global = true, env = "WALLE_LOG", default_value = "info")]
    pub log: String,

    /// Log line format on stdout (stderr for operator commands).
    #[arg(
        long,
        global = true,
        env = "WALLE_LOG_FORMAT",
        value_enum,
        default_value = "text"
    )]
    pub log_format: LogFormat,

    /// Without a subcommand walle runs its roles.
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(clap::Subcommand, Debug, Clone)]
pub enum Command {
    /// Inspect and act on parked and dead changes.
    Dlq(DlqArgs),
    /// Show what the internal log holds, or forget a removed pipeline's consumer group.
    Log(LogArgs),
    /// Act on a source's registered table schema history.
    Schemas(SchemasArgs),
    /// Generate the Python types module of a pipeline's tables, for its functions.
    Types(TypesArgs),
    /// Copy tables of a source to its pipelines, and watch or cancel those copies.
    Backfill(BackfillArgs),
    /// Re-deliver a stored range of the log to a pipeline's sink, or to one of its replay
    /// targets, and watch or cancel those replays.
    #[command(after_help = crate::replay_cmd::EXIT_CODES)]
    Replay(ReplayArgs),
    /// Try this config's transforms on the newest changes the log retains for a pipeline, or
    /// export those changes as JSON Lines for the Python SDK's tests; delivers nothing.
    Dev(DevArgs),
    /// Show the cluster of walle processes on this system DB: modes, members, leases.
    Cluster(ClusterArgs),
    /// Probe the admin listener's `/readyz` (or `/livez`) and exit 0 or 1; for images without curl.
    Health(HealthArgs),
    /// Make API tokens; needs no config.
    Token(TokenArgs),
    /// Print a new `api.session.key` (64 random bytes, base64) alone on stdout, so
    /// `WALLE_API_SESSION_KEY=$(walle session-key)` works; needs no config.
    SessionKey,
    /// Apply pending system DB migrations (walle's and etl's) and exit 0 when both are current.
    Migrate {
        /// Only report what is applied and pending; change nothing (exit 1 with anything
        /// pending).
        #[arg(long)]
        dry_run: bool,
        /// Print the migration status as JSON.
        #[arg(long)]
        json: bool,
        /// Apply nothing and exit 1 while anything is pending and a walle process on the system DB
        /// is still running (heartbeat within 30 s): migrate only with everything stopped.
        #[arg(long)]
        require_stopped: bool,
    },
    /// Validate the config, every pipeline's transform and sink; exit 1 on any failure.
    Check {
        /// Also look read-only at the system DB (and its migrations) and every source.
        #[arg(long)]
        connect: bool,
        /// Print the findings as a JSON array.
        #[arg(long)]
        json: bool,
    },
    /// Show what the config would run: sources (each with its log namespace), pipelines and, with
    /// `--connect`, the published tables each pipeline selects and its replays that have not
    /// ended. Passwords and sink configs are never printed.
    Describe {
        /// Also read each source's published tables and, from the system DB, its log namespace's
        /// physical partitions and the replays that have not ended (read-only).
        #[arg(long)]
        connect: bool,
        /// Print the description as JSON.
        #[arg(long)]
        json: bool,
    },
    /// A process pool's child (plan 16e): imports a pipeline's Python functions and answers its
    /// parent's calls over the socket that is its stdin. walle starts it; never run by hand.
    #[cfg(feature = "python")]
    #[command(hide = true)]
    PythonWorker,
}

/// What to print instead of clap's `error` for `args`, when clap's text could repeat part of a
/// key; `None` to print clap's.
pub fn redacted_usage_error(args: &[std::ffi::OsString], error: &clap::Error) -> Option<String> {
    use clap::error::{ContextKind, ContextValue, ErrorKind};
    use std::error::Error as _;

    // `walle [flags] replay [flags] start`: matching too much only hides more.
    let mut words = args.iter().skip(1);
    if !(words.any(|word| word == "replay") && words.any(|word| word == "start")) {
        return None;
    }
    let text = |kind| match error.get(kind) {
        Some(ContextValue::String(text)) => Some(text.as_str()),
        _ => None,
    };
    let message = match error.kind() {
        // These name flags only.
        ErrorKind::DisplayHelp
        | ErrorKind::DisplayVersion
        | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
        | ErrorKind::MissingSubcommand
        | ErrorKind::MissingRequiredArgument
        | ErrorKind::ArgumentConflict => return None,
        // No value was given, so none is there to repeat.
        ErrorKind::InvalidValue if text(ContextKind::InvalidValue) == Some("") => return None,
        ErrorKind::InvalidValue | ErrorKind::ValueValidation => {
            let flag = text(ContextKind::InvalidArg).unwrap_or("an argument");
            // Only a reason of a fixed text: clap's for a number out of range quotes it.
            let why = match flag.split_whitespace().next() {
                // `parse_range` has one message, which quotes nothing.
                Some("--range") => error.source().map(|e| format!(": {e}")).unwrap_or_default(),
                Some("--rate") => format!(": expected a whole number from 1 to {}", i32::MAX),
                _ => String::new(),
            };
            format!("invalid value (not shown) for '{flag}'{why}")
        }
        _ => "unexpected argument (not shown, it may be part of a key): quote each --key value \
              whole, and repeat --key for each key"
            .to_owned(),
    };
    Some(format!(
        "error: {message}\n\nFor more information, try '--help'."
    ))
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
    use crate::dlq::{DlqAction, DlqCommand, StatusArg};
    use clap::{CommandFactory, Parser};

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

    #[test]
    fn config_from_env() {
        let command = Cli::command();
        let arg = command
            .get_arguments()
            .find(|a| a.get_id() == "config")
            .expect("config arg");
        assert_eq!(arg.get_env().and_then(|e| e.to_str()), Some("WALLE_CONFIG"));
        let arg = command
            .get_arguments()
            .find(|a| a.get_id() == "log_format")
            .expect("log_format arg");
        assert_eq!(
            arg.get_env().and_then(|e| e.to_str()),
            Some("WALLE_LOG_FORMAT")
        );
    }

    #[test]
    fn log_format_json_parses() {
        assert_eq!(
            Cli::try_parse_from(["walle"]).unwrap().log_format,
            LogFormat::Text
        );
        let cli = Cli::try_parse_from(["walle", "--log-format", "json"]).unwrap();
        assert_eq!(cli.log_format, LogFormat::Json);
        let cli = Cli::try_parse_from([
            "walle",
            "dlq",
            "--log-format=json",
            "tombstones",
            "--pipeline",
            "p",
        ])
        .unwrap();
        assert_eq!(cli.log_format, LogFormat::Json);
        assert!(Cli::try_parse_from(["walle", "--log-format", "xml"]).is_err());
    }

    #[test]
    fn cluster_status_parses() {
        use crate::cluster_cmd::ClusterAction;
        let cli = Cli::try_parse_from(["walle", "cluster", "status", "--json"]).unwrap();
        let Some(Command::Cluster(args)) = cli.command else {
            panic!("{:?}", cli.command);
        };
        assert_eq!(args.action, ClusterAction::Status { json: true });
        let cli = Cli::try_parse_from(["walle", "cluster", "status"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::Cluster(ClusterArgs {
                action: ClusterAction::Status { json: false }
            }))
        ));
        assert!(Cli::try_parse_from(["walle", "cluster"]).is_err());
    }

    #[test]
    fn backfiller_help_says_it_is_part_of_the_reader() {
        let help = clap::ValueEnum::to_possible_value(&Role::Backfiller)
            .and_then(|v| v.get_help().map(ToString::to_string))
            .unwrap_or_default();
        assert!(help.contains("Part of the reader for now"), "{help}");
    }

    #[test]
    fn no_subcommand_runs() {
        let cli = Cli::try_parse_from(["walle", "--roles=worker"]).unwrap();
        assert!(cli.command.is_none());
        assert_eq!(
            cli.effective_roles().into_iter().collect::<Vec<_>>(),
            [Role::Worker]
        );
    }

    fn backfill(args: &[&str]) -> Result<crate::backfill::BackfillAction, clap::Error> {
        let cli = Cli::try_parse_from(["walle", "backfill"].iter().chain(args))?;
        let Some(Command::Backfill(args)) = cli.command else {
            panic!("not a backfill command");
        };
        Ok(args.action)
    }

    #[test]
    fn backfill_start_parses() {
        use crate::backfill::BackfillAction;
        let action = backfill(&[
            "start",
            "--source",
            "pg",
            "--table",
            "public.a",
            "--table",
            "public.b",
            "--filter",
            "id > 1",
            "--pipeline",
            "p1",
            "p2",
        ])
        .unwrap();
        assert_eq!(
            action,
            BackfillAction::Start {
                source: "pg".into(),
                table: vec!["public.a".into(), "public.b".into()],
                filter: Some("id > 1".into()),
                pipeline: vec!["p1".into(), "p2".into()],
                key: None,
                parallelism: None,
            }
        );
        assert!(backfill(&["start", "--source", "pg"]).is_err());
        assert!(backfill(&["start", "--table", "public.a"]).is_err());
        let action = backfill(&[
            "start", "--source", "pg", "--table", "public.a", "--key", "a,b",
        ])
        .unwrap();
        assert!(
            matches!(&action, BackfillAction::Start { key: Some(key), .. } if key == &["a", "b"]),
            "{action:?}"
        );
        let action = backfill(&[
            "start",
            "--source",
            "pg",
            "--table",
            "public.a",
            "--parallelism",
            "8",
        ])
        .unwrap();
        assert!(
            matches!(
                &action,
                BackfillAction::Start {
                    parallelism: Some(8),
                    ..
                }
            ),
            "{action:?}"
        );
        assert!(
            backfill(&[
                "start",
                "--source",
                "pg",
                "--table",
                "public.a",
                "--parallelism",
                "x"
            ])
            .is_err()
        );
    }

    #[test]
    fn backfill_other_actions_parse() {
        use crate::backfill::{BackfillAction, StateArg};
        assert_eq!(
            backfill(&[
                "list", "--source", "pg", "--state", "running", "failed", "--json"
            ])
            .unwrap(),
            BackfillAction::List {
                source: Some("pg".into()),
                state: vec![StateArg::Running, StateArg::Failed],
                json: true,
            }
        );
        assert_eq!(
            backfill(&["status", "bf-1", "--json"]).unwrap(),
            BackfillAction::Status {
                id: "bf-1".into(),
                json: true
            }
        );
        assert_eq!(
            backfill(&["cancel", "bf-1"]).unwrap(),
            BackfillAction::Cancel { id: "bf-1".into() }
        );
        assert!(backfill(&["cancel"]).is_err());
    }

    fn replay(args: &[&str]) -> Result<crate::replay_cmd::ReplayAction, clap::Error> {
        let cli = Cli::try_parse_from(["walle", "replay"].iter().chain(args))?;
        let Some(Command::Replay(args)) = cli.command else {
            panic!("not a replay command");
        };
        Ok(args.action)
    }

    #[test]
    fn replay_start_parses() {
        use crate::replay_cmd::{ReplayAction, StartArgs};
        use walle_core::log::Offset;
        use walle_core::replay::RequestedRange;
        let action = replay(&[
            "start",
            "--pipeline",
            "p",
            "--since",
            "2026-01-02T00:00:00Z",
            "--until",
            "2026-01-03T00:00:00+02:00",
            "--table",
            "public.a",
            "--key",
            "{\"id\": 1}",
            "--key",
            "{\"id\": 2}",
            "--target",
            "w",
            "--rate",
            "10",
            "--from-log-start",
            "--dry-run",
            "--json",
            "--yes",
            "--keys-file",
            "-",
        ])
        .unwrap();
        assert_eq!(
            action,
            ReplayAction::Start(StartArgs {
                pipeline: "p".into(),
                since: Some("2026-01-02T00:00:00Z".into()),
                until: Some("2026-01-03T00:00:00+02:00".into()),
                range: Vec::new(),
                table: vec!["public.a".into()],
                key: vec!["{\"id\": 1}".into(), "{\"id\": 2}".into()],
                keys_file: Some("-".into()),
                target: Some("w".into()),
                rate: Some(10),
                from_log_start: true,
                dry_run: true,
                json: true,
                yes: true,
                extra: Vec::new(),
            })
        );
        let ReplayAction::Start(args) = replay(&[
            "start",
            "--pipeline",
            "p",
            "--range",
            "0:1..5",
            "--range",
            "3:7..",
        ])
        .unwrap() else {
            panic!("not start");
        };
        let range = |partition, from, to: Option<u64>| RequestedRange {
            partition,
            from: Offset(from),
            to: to.map(Offset),
        };
        assert_eq!(args.range, [range(0, 1, Some(5)), range(3, 7, None)]);
    }

    #[test]
    fn replay_start_refuses_bad_arguments_naming_the_flag() {
        let since = "2026-01-02T00:00:00Z";
        for (args, flag) in [
            (vec!["start", "--since", since], "--pipeline"),
            (vec!["start", "--pipeline", "p"], "--since"),
            (
                vec![
                    "start",
                    "--pipeline",
                    "p",
                    "--since",
                    since,
                    "--range",
                    "0:1..",
                ],
                "--range",
            ),
            (
                vec!["start", "--pipeline", "p", "--until", since],
                "--since",
            ),
            (
                vec![
                    "start",
                    "--pipeline",
                    "p",
                    "--range",
                    "0:1..2",
                    "--until",
                    since,
                ],
                "--",
            ),
            (
                vec!["start", "--pipeline", "p", "--range", "0-1"],
                "--range",
            ),
            (
                vec!["start", "--pipeline", "p", "--range", "0:..5"],
                "--range",
            ),
            (
                vec!["start", "--pipeline", "p", "--range", "x:1..5"],
                "--range",
            ),
            (
                vec!["start", "--pipeline", "p", "--range", "0:1..y"],
                "--range",
            ),
            (
                vec!["start", "--pipeline", "p", "--since", since, "--rate", "x"],
                "--rate",
            ),
        ] {
            let error = replay(&args).unwrap_err().to_string();
            assert!(error.contains(flag), "{args:?}: {error}");
        }
    }

    /// A stray argument, such as part of an unquoted key, is taken rather than quoted by clap.
    #[test]
    fn replay_start_takes_stray_arguments_without_quoting_them() {
        use crate::replay_cmd::ReplayAction;
        let ReplayAction::Start(args) = replay(&[
            "start",
            "--pipeline",
            "p",
            "--since",
            "t",
            "--key",
            "{id:",
            "s3cret}",
        ])
        .unwrap() else {
            panic!("not start");
        };
        assert_eq!(args.extra, ["s3cret}"]);
        assert!(!format!("{args:?}").contains("s3cret"));
    }

    fn refused_text(args: &[&str]) -> Option<String> {
        let args: Vec<std::ffi::OsString> = std::iter::once("walle")
            .chain(args.iter().copied())
            .map(Into::into)
            .collect();
        let error = Cli::try_parse_from(&args).unwrap_err();
        redacted_usage_error(&args, &error)
    }

    /// An unquoted key can split into words that clap reads as flags: none is repeated.
    #[test]
    fn replay_start_usage_errors_repeat_no_value() {
        let base = ["replay", "start", "--pipeline", "p", "--since", "t"];
        for more in [
            &["--key", "{id:", "--s3cret}"][..],
            &["--key", "{id:", "-s3cret}"],
            &["--dry-run=s3cret}"],
            &["--rate", "s3cret}"],
        ] {
            let args: Vec<&str> = base.iter().chain(more).copied().collect();
            let text = refused_text(&args).unwrap_or_else(|| panic!("clap's text: {more:?}"));
            assert!(!text.contains("s3cret"), "{text}");
            assert!(!text.contains("-s"), "{text}");
            assert!(text.starts_with("error: "), "{text}");
        }
        let rate = refused_text(&[
            "replay",
            "start",
            "--pipeline",
            "p",
            "--since",
            "t",
            "--rate",
            "x",
        ]);
        assert!(rate.is_some_and(|t| t.contains("--rate")));
        let range = refused_text(&["replay", "--log", "warn", "start", "--range", "s3cret"]);
        let range = range.expect("redacted");
        assert!(
            range.contains("--range") && range.contains("P:FROM..TO"),
            "{range}"
        );
        assert!(!range.contains("s3cret"), "{range}");
        // Errors that name only flags are clap's to print, as are other commands'.
        assert_eq!(refused_text(&["replay", "start", "--since", "t"]), None);
        assert_eq!(refused_text(&["replay", "list", "--stat"]), None);
        assert_eq!(refused_text(&["backfill", "start", "--nope"]), None);
    }

    /// Clap's own reason for a number out of range quotes it, and a key can be a number.
    #[test]
    fn replay_start_numbers_out_of_range_are_not_repeated() {
        let base = ["replay", "start", "--pipeline", "p"];
        let since = ["--since", "t"];
        for (more, secret, expected) in [
            (
                &["--rate", "9007199254740993"][..],
                "9007199254740993",
                "from 1 to 2147483647",
            ),
            (&["--rate=-5"], "-5", "from 1 to 2147483647"),
            (&["--rate=4294967296"], "4294967296", "from 1 to 2147483647"),
            (&["--range", "4294967296:1..2"], "4294967296", "P:FROM..TO"),
            (
                &["--range", "0:18446744073709551616.."],
                "18446744073709551616",
                "P:FROM..TO",
            ),
            (
                &["--range", "0:1..99999999999999999999"],
                "99999999999999999999",
                "P:FROM..TO",
            ),
        ] {
            let selection: &[&str] = match more[0] {
                "--range" => &[],
                _ => &since,
            };
            let args: Vec<&str> = base.iter().chain(selection).chain(more).copied().collect();
            let text = refused_text(&args).unwrap_or_else(|| panic!("clap's text: {more:?}"));
            assert!(!text.contains(secret), "{text}");
            assert!(text.contains(expected), "{text}");
            assert!(text.contains(&more[0][..6]), "{text}");
        }
    }

    #[test]
    fn replay_help_states_the_exit_codes() {
        let mut command = Cli::command();
        let replay = command.find_subcommand_mut("replay").expect("replay");
        let mut helps = vec![replay.render_long_help().to_string()];
        for name in ["start", "cancel"] {
            let sub = replay.find_subcommand_mut(name).expect(name);
            helps.push(sub.render_long_help().to_string());
        }
        for help in helps {
            for code in [
                "Exit codes:",
                "  0  ",
                "  1  ",
                "  2  ",
                "  5  ",
                "  6  ",
                "  7  ",
            ] {
                assert!(help.contains(code), "{code:?}: {help}");
            }
        }
    }

    #[test]
    fn replay_other_actions_parse() {
        use crate::replay_cmd::{ReplayAction, StateArg};
        assert_eq!(
            replay(&[
                "list",
                "--pipeline",
                "p",
                "--state",
                "running",
                "--state",
                "failed",
                "--json"
            ])
            .unwrap(),
            ReplayAction::List {
                pipeline: Some("p".into()),
                state: vec![StateArg::Running, StateArg::Failed],
                json: true,
            }
        );
        assert_eq!(
            replay(&["status", "rp-1-0a", "--json"]).unwrap(),
            ReplayAction::Status {
                id: "rp-1-0a".into(),
                json: true
            }
        );
        assert_eq!(
            replay(&["cancel", "rp-1-0a", "--yes"]).unwrap(),
            ReplayAction::Cancel {
                id: "rp-1-0a".into(),
                yes: true
            }
        );
        assert!(replay(&["cancel"]).is_err());
        assert!(replay(&["list", "--state", "done"]).is_err());
    }

    #[test]
    fn replay_help_warns_about_arguments() {
        let mut command = Cli::command();
        let help = command
            .find_subcommand_mut("replay")
            .and_then(|c| c.find_subcommand_mut("start"))
            .expect("replay start")
            .render_long_help()
            .to_string();
        for expected in ["process list", "shell history", "--keys-file"] {
            assert!(help.contains(expected), "{expected}: {help}");
        }
    }

    fn dlq(args: &[&str]) -> Result<(Cli, DlqCommand), clap::Error> {
        let cli = Cli::try_parse_from(["walle", "dlq"].iter().chain(args))?;
        let Some(Command::Dlq(args)) = cli.command.clone() else {
            panic!("not a dlq command");
        };
        let cmd = args.clone().into_command().map_err(|e| {
            Cli::command().error(clap::error::ErrorKind::MissingRequiredArgument, e)
        })?;
        Ok((cli, cmd))
    }

    #[test]
    fn dlq_list_parses() {
        let (cli, cmd) = dlq(&[
            "list",
            "--config",
            "c.yaml",
            "--pipeline",
            "p",
            "--status",
            "dead",
            "--partition",
            "3",
            "--limit",
            "7",
            "--json",
        ])
        .unwrap();
        assert_eq!(cli.config, std::path::PathBuf::from("c.yaml"));
        assert_eq!(cmd.pipeline, "p");
        let DlqAction::List {
            status,
            partition,
            limit,
            json,
        } = cmd.action
        else {
            panic!("not list");
        };
        assert_eq!(status, Some(StatusArg::Dead));
        assert_eq!((partition, limit, json), (Some(3), 7, true));
    }

    #[test]
    fn dlq_list_defaults() {
        let (cli, cmd) = dlq(&["list", "--pipeline", "p"]).unwrap();
        assert_eq!(cli.config, std::path::PathBuf::from("walle.yaml"));
        let DlqAction::List {
            status,
            partition,
            limit,
            json,
        } = cmd.action
        else {
            panic!("not list");
        };
        assert_eq!((status, partition, limit, json), (None, None, 50, false));
    }

    #[test]
    fn global_flags_work_before_the_subcommand() {
        let cli = Cli::try_parse_from([
            "walle",
            "--config",
            "c.yaml",
            "dlq",
            "tombstones",
            "--pipeline",
            "p",
        ])
        .unwrap();
        assert_eq!(cli.config, std::path::PathBuf::from("c.yaml"));
    }

    #[test]
    fn dlq_requires_pipeline() {
        assert!(dlq(&["list"]).is_err());
    }

    #[test]
    fn id_flag_repeats() {
        let (_, cmd) = dlq(&["retry", "--pipeline", "p", "--id", "1", "--id", "2", "3"]).unwrap();
        let DlqAction::Retry { id, all_dead } = cmd.action else {
            panic!("not retry")
        };
        assert_eq!((id, all_dead), (vec![1, 2, 3], false));
    }

    #[test]
    fn retry_and_discard_need_exactly_one_target() {
        assert!(dlq(&["retry", "--pipeline", "p"]).is_err());
        assert!(dlq(&["retry", "--pipeline", "p", "--id", "1", "--all-dead"]).is_err());
        assert!(dlq(&["discard", "--pipeline", "p"]).is_err());
        assert!(dlq(&["discard", "--pipeline", "p", "--all-dead", "--all", "--yes"]).is_err());
        assert!(dlq(&["skip", "--pipeline", "p"]).is_err());
    }

    #[test]
    fn discard_all_requires_yes() {
        assert!(dlq(&["discard", "--pipeline", "p", "--all"]).is_err());
        let (_, cmd) = dlq(&["discard", "--pipeline", "p", "--all", "--yes"]).unwrap();
        assert!(matches!(
            cmd.action,
            DlqAction::Discard {
                all: true,
                yes: true,
                ..
            }
        ));
    }

    #[test]
    fn schemas_forget_parses() {
        use crate::schemas::SchemasAction;
        let cli = Cli::try_parse_from([
            "walle",
            "schemas",
            "forget",
            "--source",
            "pg",
            "--table",
            "public.items",
            "--config",
            "c.yaml",
        ])
        .unwrap();
        assert_eq!(cli.config, std::path::PathBuf::from("c.yaml"));
        let Some(Command::Schemas(args)) = cli.command else {
            panic!("not a schemas command");
        };
        assert_eq!(
            args.action,
            SchemasAction::Forget {
                source: "pg".into(),
                table: "public.items".into(),
            }
        );
        assert!(Cli::try_parse_from(["walle", "schemas", "forget", "--source", "pg"]).is_err());
    }

    #[test]
    fn health_parses() {
        let cli = Cli::try_parse_from(["walle", "health"]).unwrap();
        let Some(Command::Health(args)) = cli.command else {
            panic!("not a health command");
        };
        assert_eq!(
            (args.url, args.live, args.timeout),
            (None, false, std::time::Duration::from_secs(2))
        );
        let cli = Cli::try_parse_from([
            "walle",
            "health",
            "--url",
            "http://h:1/x",
            "--live",
            "--timeout",
            "500ms",
        ])
        .unwrap();
        let Some(Command::Health(args)) = cli.command else {
            panic!("not a health command");
        };
        assert_eq!(args.url.as_deref(), Some("http://h:1/x"));
        assert!(args.live);
        assert_eq!(args.timeout, std::time::Duration::from_millis(500));
    }

    #[test]
    fn token_create_parses() {
        use crate::token::{RoleArg, TokenAction};
        let action = |args: &[&str]| {
            let cli = Cli::try_parse_from(["walle", "token", "create"].iter().chain(args))?;
            let Some(Command::Token(args)) = cli.command else {
                panic!("not a token command");
            };
            Ok::<_, clap::Error>(args.action)
        };
        assert_eq!(
            action(&["--id", "ci"]).unwrap(),
            TokenAction::Create {
                id: "ci".into(),
                role: RoleArg::Viewer,
                data_read: false,
            }
        );
        assert_eq!(
            action(&["--id", "ci", "--role", "operator", "--data-read"]).unwrap(),
            TokenAction::Create {
                id: "ci".into(),
                role: RoleArg::Operator,
                data_read: true,
            }
        );
        assert!(action(&[]).is_err());
        assert!(action(&["--id", "ci", "--role", "root"]).is_err());
    }

    #[test]
    fn session_key_parses() {
        let cli = Cli::try_parse_from(["walle", "session-key"]).unwrap();
        assert!(matches!(cli.command, Some(Command::SessionKey)));
        assert!(Cli::try_parse_from(["walle", "session-key", "extra"]).is_err());
    }

    #[test]
    fn migrate_require_stopped_parses() {
        let cli = Cli::try_parse_from(["walle", "migrate"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::Migrate {
                require_stopped: false,
                ..
            })
        ));
        let cli = Cli::try_parse_from(["walle", "migrate", "--require-stopped"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::Migrate {
                require_stopped: true,
                dry_run: false,
                json: false
            })
        ));
    }

    #[test]
    fn check_parses() {
        let cli = Cli::try_parse_from(["walle", "check"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::Check {
                connect: false,
                json: false
            })
        ));
        let cli = Cli::try_parse_from([
            "walle",
            "check",
            "--connect",
            "--json",
            "--config",
            "c.yaml",
        ])
        .unwrap();
        assert_eq!(cli.config, std::path::PathBuf::from("c.yaml"));
        assert!(matches!(
            cli.command,
            Some(Command::Check {
                connect: true,
                json: true
            })
        ));
    }

    #[test]
    fn tombstones_parses() {
        let (_, cmd) = dlq(&["tombstones", "--pipeline", "p", "--limit", "5", "--json"]).unwrap();
        assert!(matches!(
            cmd.action,
            DlqAction::Tombstones {
                limit: 5,
                json: true
            }
        ));
    }

    #[test]
    fn log_parses() {
        use crate::log_cmd::LogAction;
        let cli = Cli::try_parse_from(["walle", "log", "status", "--json"]).unwrap();
        let Some(Command::Log(args)) = cli.command else {
            panic!("not a log command");
        };
        assert_eq!(args.action, LogAction::Status { json: true });
        let cli = Cli::try_parse_from(["walle", "log", "forget-group", "p1", "--yes"]).unwrap();
        let Some(Command::Log(args)) = cli.command else {
            panic!("not a log command");
        };
        assert_eq!(
            args.action,
            LogAction::ForgetGroup {
                id: "p1".into(),
                yes: true
            }
        );
        assert!(Cli::try_parse_from(["walle", "log", "forget-group"]).is_err());
        assert!(Cli::try_parse_from(["walle", "log"]).is_err());
    }
}
