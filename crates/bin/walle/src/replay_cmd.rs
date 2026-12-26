//! `walle replay`: operator commands over replays of the log.
//!
//! A thin layer over [`walle_api::ops::replay`], which validates, resolves, creates and audits
//! for the API too. [`run_replay`] works against any stores and writes to any [`Write`], so it is
//! testable without a database or a terminal; [`connect_and_run_replay`] is the thin production
//! wrapper. The commands only record intent in the system DB: a running walle picks a replay up
//! (or stops a cancelled one) within a poll interval. Nothing here connects to a source or a sink.
//!
//! **Keys are row data.** No message of this module quotes one: what does not parse is named by
//! its flag and position, and a replay's stored keys are counted, never printed.

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::io::{BufRead, IsTerminal as _, Read as _, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use serde_json::{Map, Value as Json};
use tokio::sync::Semaphore;
use walle_api::cluster::ClusterSource;
use walle_api::ops::replay::{self as ops, Cancelled, Deps, Field, OpError, Preview, StartRequest};
use walle_api::routes::replays::{ReplayPreview, view};
use walle_core::SourceId;
use walle_core::audit::{AuditError, AuditStore};
use walle_core::cluster::ClusterMode;
use walle_core::log::{LogError, LogStore, Offset};
use walle_core::replay::{Replay, ReplayError, ReplayState, RequestedRange, Selection};
use walle_core::schema::SchemaError;

use crate::config::Config;
use crate::run::{PoolClusterView, RunError};
use crate::system::{PoolRole, Purpose, SystemDb};

/// The exit code of an argument that cannot be used, as clap's.
pub const USAGE_EXIT: u8 = 2;

/// The exit code of a selection with nothing in it. 3 and 4 are `walle dev`'s.
pub const NOTHING_EXIT: u8 = 5;

/// The exit code of a start that may or may not have created its replay.
pub const UNKNOWN_EXIT: u8 = 6;

/// The exit code of a replay that was created or cancelled and could not be reported.
pub const UNREPORTED_EXIT: u8 = 7;

/// The exit codes, as the help states them.
pub const EXIT_CODES: &str = "Exit codes:
  0  done, also when a replay to cancel was cancelled already
  1  any other refusal or failure; no replay was created, and a cancel may be run again
  2  usage error
  5  nothing to replay: the selection holds nothing
  6  unknown whether the replay was created: check `walle replay list` before trying again
  7  the replay was created or cancelled but could not be reported: check `walle replay status`";

/// The most `--keys-file` may hold: far more than the most keys of a replay need.
const MAX_KEYS_FILE: u64 = 1 << 20;

const BESIDE_LIVE: &str = "Replayed changes go out beside live ones: walle does not pause live \
     delivery or order the two.";

/// `walle replay <action>`, as parsed.
#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct ReplayArgs {
    #[command(subcommand)]
    pub action: ReplayAction,
}

/// A replay action.
#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum ReplayAction {
    /// Re-deliver a time range or offset ranges of a pipeline's log. Shows what it would
    /// replay, then asks.
    ///
    /// Command-line arguments are visible in the process list and in shell history. Keys are row
    /// data: give them with `--keys-file` (`-` reads standard input) to keep them out of both.
    #[command(after_help = EXIT_CODES)]
    Start(StartArgs),
    /// Show replays, newest first.
    List {
        /// Only this pipeline's.
        #[arg(long)]
        pipeline: Option<String>,
        /// Only replays in this state; repeatable.
        #[arg(long, value_enum, num_args = 1..)]
        state: Vec<StateArg>,
        /// Print one JSON array, in the shape of `GET /api/v1/replays`.
        #[arg(long)]
        json: bool,
    },
    /// Show one replay with its progress.
    Status {
        /// The replay's id, `rp-<n>-<random>`.
        id: String,
        /// Print one JSON object, in the shape of `GET /api/v1/replays/{id}`.
        #[arg(long)]
        json: bool,
    },
    /// Stop a pending or running replay. Changes already delivered stay delivered.
    #[command(after_help = EXIT_CODES)]
    Cancel {
        /// The replay's id, `rp-<n>-<random>`.
        id: String,
        /// Do not ask for confirmation.
        #[arg(long)]
        yes: bool,
    },
}

/// `walle replay start`. Its `Debug` counts the keys instead of showing them.
#[derive(clap::Args, Clone, Default, PartialEq, Eq)]
#[command(group(clap::ArgGroup::new("selection").required(true).args(["since", "range"])))]
pub struct StartArgs {
    /// Id of the pipeline (as in the config).
    #[arg(long)]
    pub pipeline: String,
    /// Replay what was appended to the log from this time on: RFC 3339 with an offset, such as
    /// 2026-01-02T03:04:05Z.
    #[arg(long, value_name = "TIME")]
    pub since: Option<String>,
    /// Up to this time, exclusive: RFC 3339 with an offset. Default: now.
    #[arg(
        long,
        value_name = "TIME",
        requires = "since",
        conflicts_with = "range"
    )]
    pub until: Option<String>,
    /// Offsets `[FROM, TO)` of partition P, repeatable, one per partition. Without TO: the
    /// partition's end now.
    #[arg(long, value_name = "P:FROM..TO", value_parser = parse_range)]
    pub range: Vec<RequestedRange>,
    /// Only this table, as `schema.table`; repeatable. Default: every table the pipeline
    /// selects.
    #[arg(long, value_name = "SCHEMA.TABLE")]
    pub table: Vec<String>,
    /// Only changes with this key, of the one `--table`: a JSON object of every key column, such
    /// as '{"id": 42}'; repeatable. Visible in the process list and shell history: see
    /// `--keys-file`.
    #[arg(long, value_name = "JSON", allow_hyphen_values = true)]
    pub key: Vec<String>,
    /// Read keys from this file, or from standard input with `-`: a JSON array of key objects,
    /// or one object per line. Adds to `--key`.
    #[arg(long, value_name = "PATH")]
    pub keys_file: Option<PathBuf>,
    /// Deliver to this replay target of the pipeline (`replay.targets`). Default: the
    /// pipeline's own sink.
    #[arg(long, value_name = "NAME")]
    pub target: Option<String>,
    /// Most changes per second. Default: no limit.
    #[arg(long, value_name = "N")]
    pub rate: Option<u32>,
    /// Where part of the selection was trimmed, replay what is left instead of refusing.
    #[arg(long)]
    pub from_log_start: bool,
    /// Only show what would be replayed, or why not; creates and holds nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Print JSON on standard output, in the shape of the API; messages go to standard error.
    #[arg(long)]
    pub json: bool,
    /// Start without asking.
    #[arg(long)]
    pub yes: bool,
    /// Takes stray arguments, so that they are refused without being quoted: an unquoted key
    /// splits into several.
    #[arg(hide = true)]
    pub extra: Vec<String>,
}

impl fmt::Debug for StartArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StartArgs")
            .field("pipeline", &self.pipeline)
            .field("since", &self.since)
            .field("until", &self.until)
            .field("range", &self.range)
            .field("table", &self.table)
            .field("key", &format_args!("<{} redacted>", self.key.len()))
            .field("keys_file", &self.keys_file)
            .field("target", &self.target)
            .field("rate", &self.rate)
            .field("from_log_start", &self.from_log_start)
            .field("dry_run", &self.dry_run)
            .field("json", &self.json)
            .field("yes", &self.yes)
            .field("extra", &format_args!("<{} redacted>", self.extra.len()))
            .finish()
    }
}

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateArg {
    Pending,
    Running,
    Completed,
    Cancelled,
    Failed,
}

impl From<StateArg> for ReplayState {
    fn from(s: StateArg) -> Self {
        match s {
            StateArg::Pending => Self::Pending,
            StateArg::Running => Self::Running,
            StateArg::Completed => Self::Completed,
            StateArg::Cancelled => Self::Cancelled,
            StateArg::Failed => Self::Failed,
        }
    }
}

/// `P:FROM..TO`, `TO` optional.
fn parse_range(text: &str) -> Result<RequestedRange, String> {
    let bad = || "expected P:FROM..TO, such as 0:10..20, or 0:10.. to the end".to_owned();
    let (partition, offsets) = text.split_once(':').ok_or_else(bad)?;
    let (from, to) = offsets.split_once("..").ok_or_else(bad)?;
    let offset = |t: &str| t.parse().map(Offset).map_err(|_| bad());
    Ok(RequestedRange {
        partition: partition.parse().map_err(|_| bad())?,
        from: offset(from)?,
        to: match to {
            "" => None,
            to => Some(offset(to)?),
        },
    })
}

/// Why a command failed. No text quotes a key.
#[derive(Debug, thiserror::Error)]
pub enum ReplayCliError {
    /// A shared operation refused; the text names the flag.
    #[error("{message}")]
    Op {
        message: String,
        #[source]
        error: Box<OpError>,
    },
    /// An argument that is not what its flag takes.
    #[error("{0}")]
    Usage(String),
    #[error("not confirmed: pass --yes to {0} a replay without a terminal")]
    ConfirmationRequired(&'static str),
    #[error("aborted")]
    Aborted,
    #[error("replay already {0}: nothing to cancel")]
    Ended(ReplayState),
    #[error("the log has not started yet (no walle process has run against this system DB)")]
    LogNotStarted,
    #[error("source {0} has nothing in the log yet: its reader has not run")]
    NothingInLog(String),
    #[error("{0}")]
    Config(String),
    #[error(transparent)]
    System(#[from] RunError),
    #[error("cannot reach the system DB: {0}")]
    Connect(#[from] sqlx::Error),
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Replays(#[from] ReplayError),
    #[error(transparent)]
    Schemas(#[from] SchemaError),
    #[error(transparent)]
    Audit(#[from] AuditError),
    #[error(transparent)]
    Controls(#[from] walle_core::control::ControlError),
    #[error(transparent)]
    Instances(#[from] walle_core::instances::InstanceError),
    /// The replay is as the command meant to leave it, whatever could be said of it.
    #[error(
        "replay {id} {done}, but its output could not be written ({cause}): see `walle replay \
         status {id}`"
    )]
    Unreported {
        id: String,
        done: &'static str,
        cause: Box<ReplayCliError>,
    },
    #[error("cannot write output: {0}")]
    Io(#[from] std::io::Error),
    #[error("cannot encode output: {0}")]
    Json(#[from] serde_json::Error),
}

impl ReplayCliError {
    /// The process's exit code.
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Op { error, .. } => match **error {
                OpError::Empty(_) => NOTHING_EXIT,
                OpError::Unavailable(what) if what == ops::START_UNKNOWN => UNKNOWN_EXIT,
                _ => 1,
            },
            Self::Usage(_) => USAGE_EXIT,
            Self::Unreported { .. } => UNREPORTED_EXIT,
            _ => 1,
        }
    }
}

/// What the commands work with.
#[derive(Clone, Copy)]
pub struct Env<'a> {
    pub deps: Deps<'a>,
    pub audit: &'a dyn AuditStore,
    /// The audit record's actor.
    pub actor: &'a str,
    /// The config's path, as messages name it.
    pub config: &'a Path,
}

/// Where a command reads answers and writes.
pub struct Io<'a> {
    /// Standard input: the answer to a question.
    pub input: &'a mut dyn BufRead,
    /// Whether `input` is a terminal, so that a question can be asked.
    pub interactive: bool,
    pub out: &'a mut dyn Write,
    /// Messages that are not the result, under `--json`.
    pub err: &'a mut dyn Write,
}

/// Connect to the config's system DB and run `action` against it.
pub async fn connect_and_run_replay(
    config: &Config,
    config_path: &Path,
    action: ReplayAction,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), ReplayCliError> {
    let stdin = std::io::stdin();
    let interactive = stdin.is_terminal();
    let mut input = stdin.lock();
    let system = SystemDb::connect(config, Purpose::Cli).await?;
    // A log that never started has no `log_meta` row: opening it would create the log with this
    // config's partition count, and a replay needs what is in one.
    if !system.log_started(PoolRole::Api).await? {
        return match action {
            ReplayAction::List { json: true, .. } => Ok(writeln!(out, "[]")?),
            ReplayAction::List { json: false, .. } => Ok(()),
            ReplayAction::Status { id, .. } | ReplayAction::Cancel { id, .. } => {
                Err(refused(OpError::NotFound(id), "", config_path))
            }
            ReplayAction::Start(_) => Err(ReplayCliError::LogNotStarted),
        };
    }
    let catalog = crate::describe::catalog(config).map_err(ReplayCliError::Config)?;
    // Only the namespaces that exist: opening creates one.
    let namespaces = system.log_namespaces(PoolRole::Api).await?;
    let existing = namespaces.namespaces().await?;
    let mut logs: BTreeMap<SourceId, Arc<dyn LogStore>> = BTreeMap::new();
    for source in &config.sources {
        if existing.iter().any(|n| n.id == source.id) {
            let id = SourceId::from(source.id.as_str());
            let view = namespaces.open(&id).await?;
            logs.insert(id, view);
        }
    }
    if let ReplayAction::Start(args) = &action
        && let Some(pipeline) = config.pipelines.iter().find(|p| p.id == args.pipeline)
        && !logs.contains_key(&SourceId::from(pipeline.source.as_str()))
    {
        return Err(ReplayCliError::NothingInLog(pipeline.source.clone()));
    }
    let replays = system.replays(PoolRole::Api).await?;
    let schemas = system.schemas(PoolRole::Api).await?;
    let instances = system.instances(PoolRole::Api).await?;
    let retention = system.retention(PoolRole::Api).await?;
    let controls = system.controls_store(PoolRole::Api).await?;
    let cluster = match system.pg_pool(PoolRole::Api) {
        Some(pool) if config.cluster_mode() == ClusterMode::Distributed => {
            Some(PoolClusterView(pool?))
        }
        _ => None,
    };
    let audit = system.audit(PoolRole::Api).await?;
    let resolves = Semaphore::new(ops::MAX_CONCURRENT_RESOLVES);
    let actor = crate::log_cmd::actor();
    let env = Env {
        deps: Deps {
            catalog: &catalog,
            logs: &logs,
            replays: replays.as_ref(),
            schemas: schemas.as_ref(),
            instances: instances.as_ref(),
            controls: controls.as_ref(),
            cluster: cluster.as_ref().map(|c| c as &dyn ClusterSource),
            retention: retention.as_ref(),
            resolves: &resolves,
        },
        audit: audit.as_ref(),
        actor: &actor,
        config: config_path,
    };
    let io = Io {
        input: &mut input,
        interactive,
        out,
        err,
    };
    run_replay(env, action, io).await
}

/// Run `action`.
pub async fn run_replay(
    env: Env<'_>,
    action: ReplayAction,
    io: Io<'_>,
) -> Result<(), ReplayCliError> {
    match action {
        ReplayAction::Start(args) => start(env, args, io).await,
        ReplayAction::List {
            pipeline,
            state,
            json,
        } => list(env, pipeline, state, json, io.out).await,
        ReplayAction::Status { id, json } => status(env, &id, json, io.out).await,
        ReplayAction::Cancel { id, yes } => cancel(env, &id, yes, io).await,
    }
}

/// `error` with the flag it is about, in the words of the command line. `pipeline` is the one
/// asked for.
fn refused(error: OpError, pipeline: &str, config: &Path) -> ReplayCliError {
    refused_keys(error, pipeline, config, "--key")
}

/// [`refused`] where the keys came from `keys`.
fn refused_keys(error: OpError, pipeline: &str, config: &Path, keys: &str) -> ReplayCliError {
    // What is no replay id is not repeated, nor kept in the error: it can be row data.
    let error = match error {
        OpError::NotFound(id) if !ops::is_replay_id(&id) => OpError::NotFound(String::new()),
        other => other,
    };
    let message = match &error {
        OpError::UnknownPipeline(id) => format!(
            "--pipeline: pipeline {id:?} is not in the config {}",
            config.display()
        ),
        OpError::NotFound(id) if id.is_empty() => {
            "replay not found: what was given is not a replay id, rp-<n>-<random> (not shown)"
                .to_owned()
        }
        OpError::UnknownTarget(target) => {
            format!("--target: pipeline {pipeline} has no replay target {target:?}")
        }
        OpError::Invalid { field, message } => with_flag(*field, message, keys),
        OpError::Unavailable(what) if *what == ops::START_UNKNOWN => {
            "replay store unavailable: the replay may have been created; check `walle replay \
             list` before trying again"
                .to_owned()
        }
        OpError::Empty(text) => format!("nothing to replay: {text}"),
        other => other.to_string(),
    };
    ReplayCliError::Op {
        message,
        error: Box::new(error),
    }
}

/// `message` with the flag of the request's `field`; `keys` names where the keys came from.
fn with_flag(field: Option<Field>, message: &str, keys: &str) -> String {
    let flag = match field {
        None => return message.to_owned(),
        Some(Field::Since) => "--since",
        Some(Field::Until) => "--until",
        Some(Field::Ranges) => "--range",
        Some(Field::Tables) => "--table",
        Some(Field::Keys) => keys,
        Some(Field::Rate) => "--rate",
    };
    // These fields' messages begin with their names: they take the dashes, not the name twice.
    let named = matches!(field, Some(Field::Since | Field::Until | Field::Rate));
    match named && message.starts_with(&flag[2..]) {
        true => format!("--{message}"),
        false => format!("{flag}: {message}"),
    }
}

/// The trimmed selection, one line per partition with what was asked for and where the log
/// starts.
fn trimmed(error: &OpError, since: Option<&str>) -> Option<String> {
    let OpError::Trimmed { keep_is_zero, .. } = error else {
        return None;
    };
    let partitions = error.partitions();
    let certain = partitions.iter().any(|p| p.deleted);
    let mut text = match certain {
        true => "replay_range_trimmed: entries of the selection were trimmed",
        false => "replay_range_trimmed: entries of the selection may have been deleted",
    }
    .to_owned();
    for p in partitions {
        let asked = match p.from {
            Some(from) => format!("offset {from}"),
            None => format!("what was appended since {}", since.unwrap_or("then")),
        };
        let _ = write!(
            text,
            "\n  partition {}{}: asked for {asked}; the log starts at {}",
            p.partition,
            if certain && !p.deleted {
                " (possibly)"
            } else {
                ""
            },
            p.start
        );
        if let Some(at) = p.oldest_append_at {
            let _ = write!(text, " (oldest retained entry appended at {at})");
        } else if p.from.is_none() {
            text.push_str(" (nothing is retained)");
        }
    }
    text.push_str("\npass --from-log-start to replay what is left");
    if *keep_is_zero {
        text.push('\n');
        text.push_str(ops::KEEP_IS_ZERO);
    }
    Some(text)
}

/// The keys of `--key` and `--keys-file`. No message quotes what was given.
fn keys(
    args: &StartArgs,
    input: &mut dyn BufRead,
) -> Result<Vec<Map<String, Json>>, ReplayCliError> {
    let usage = |text: String| ReplayCliError::Usage(text);
    let mut keys = Vec::new();
    for (text, nth) in args.key.iter().zip(1..) {
        // The serde error can quote the value, so it is not passed on.
        let key = serde_json::from_str(text)
            .map_err(|_| usage(format!("--key: key {nth} is not a JSON object")))?;
        keys.push(key);
    }
    let Some(path) = &args.keys_file else {
        return Ok(keys);
    };
    let text = read_keys_file(path, input)?;
    let before = keys.len();
    for value in serde_json::Deserializer::from_str(&text).into_iter::<Json>() {
        let value =
            value.map_err(|e| usage(format!("--keys-file: not JSON at line {}", e.line())))?;
        let items = match value {
            Json::Array(items) => items,
            one => vec![one],
        };
        for item in items {
            let Json::Object(key) = item else {
                return Err(usage(format!(
                    "--keys-file: key {} is not a JSON object",
                    keys.len() - before + 1
                )));
            };
            keys.push(key);
        }
    }
    // No keys selects every key: an empty file must not widen the replay.
    if keys.len() == before {
        return Err(usage("--keys-file: there is no key in it".to_owned()));
    }
    Ok(keys)
}

/// The text of `--keys-file`, at most [`MAX_KEYS_FILE`] bytes of it.
fn read_keys_file(path: &Path, input: &mut dyn BufRead) -> Result<String, ReplayCliError> {
    let usage = |text: String| ReplayCliError::Usage(text);
    let mut bytes = Vec::new();
    let limit = MAX_KEYS_FILE + 1;
    if path.as_os_str() == "-" {
        input
            .take(limit)
            .read_to_end(&mut bytes)
            .map_err(|e| usage(format!("--keys-file: cannot read standard input: {e}")))?;
    } else {
        std::fs::File::open(path)
            .and_then(|file| file.take(limit).read_to_end(&mut bytes))
            .map_err(|e| usage(format!("--keys-file: cannot read {}: {e}", path.display())))?;
    }
    if bytes.len() as u64 > MAX_KEYS_FILE {
        return Err(usage("--keys-file: larger than 1 MiB".to_owned()));
    }
    String::from_utf8(bytes).map_err(|_| usage("--keys-file: not UTF-8".to_owned()))
}

/// Asks `question` on `to`; anything but yes aborts.
fn confirm(
    question: &str,
    action: &'static str,
    interactive: bool,
    input: &mut dyn BufRead,
    to: &mut dyn Write,
) -> Result<(), ReplayCliError> {
    if !interactive {
        return Err(ReplayCliError::ConfirmationRequired(action));
    }
    write!(to, "{question} [y/N] ")?;
    to.flush()?;
    let mut answer = String::new();
    input.read_line(&mut answer)?;
    match matches!(answer.trim(), "y" | "Y" | "yes" | "Yes") {
        true => Ok(()),
        false => Err(ReplayCliError::Aborted),
    }
}

async fn start(env: Env<'_>, args: StartArgs, io: Io<'_>) -> Result<(), ReplayCliError> {
    let Io {
        input,
        interactive,
        out,
        err,
    } = io;
    if !args.extra.is_empty() {
        return Err(ReplayCliError::Usage(
            "unexpected argument (not shown, it may be part of a key): quote each --key value \
             whole, and repeat --key for each key"
                .to_owned(),
        ));
    }
    let request = StartRequest {
        since: args.since.clone(),
        until: args.until.clone(),
        ranges: args.range.clone(),
        tables: args.table.clone(),
        keys: keys(&args, input)?,
        target: args.target.clone(),
        rate: args.rate,
        from_log_start: args.from_log_start,
    };
    let Env {
        deps,
        audit,
        actor,
        config,
    } = env;
    let keys_from = match (args.keys_file.is_some(), args.key.is_empty()) {
        (true, true) => "--keys-file",
        (true, false) => "--key, --keys-file",
        (false, _) => "--key",
    };
    let fail = |error: OpError| match trimmed(&error, request.since.as_deref()) {
        Some(message) => ReplayCliError::Op {
            message,
            error: Box::new(error),
        },
        None => refused_keys(error, &args.pipeline, config, keys_from),
    };
    let preview = ops::dry_run_audited(deps, audit, actor, &args.pipeline, &request)
        .await
        .map_err(fail)?;
    let routed = preview.routed().map(|text| format!("warning: {text}"));
    let shown = preview_text(deps, config, &args.pipeline, &request, &preview);
    if args.dry_run {
        if args.json {
            serde_json::to_writer(&mut *out, &ReplayPreview::from(preview))?;
            writeln!(out)?;
            if let Some(routed) = &routed {
                writeln!(err, "{routed}")?;
            }
            writeln!(err, "{BESIDE_LIVE}")?;
        } else {
            writeln!(out, "{shown}{BESIDE_LIVE}")?;
        }
        return Ok(());
    }
    // Under `--json` standard output holds only the replay.
    let to: &mut dyn Write = if args.json { &mut *err } else { &mut *out };
    writeln!(to, "{shown}{BESIDE_LIVE}")?;
    if !args.yes {
        confirm("Start this replay?", "start", interactive, input, to)?;
    }
    let replay = ops::start_audited(deps, audit, actor, &args.pipeline, &request)
        .await
        .map_err(fail)?;
    // The replay exists whatever can be read or written from here on.
    let id = replay.id.0.clone();
    let report = async {
        if args.json {
            let read = ops::progress(deps, vec![replay.clone()]).await;
            let (replay, progress) =
                read.ok()
                    .and_then(|mut read| read.pop())
                    .unwrap_or_else(|| {
                        let progress = ops::recorded_progress(deps.catalog, &replay);
                        (replay, progress)
                    });
            serde_json::to_writer(&mut *out, &shown_view(replay, progress))?;
            writeln!(out)?;
        } else {
            writeln!(out, "{}\t{}\t{}", replay.id, replay.pipeline, replay.state)?;
            let held: Vec<_> = replay
                .ranges
                .iter()
                .map(|r| (r.partition, r.from, r.to))
                .collect();
            let previewed: Vec<_> = preview
                .ranges
                .iter()
                .map(|r| (r.partition, r.from, r.to))
                .collect();
            if held != previewed {
                writeln!(err, "the ranges moved since they were shown; it holds:")?;
                for (partition, from, to) in held {
                    writeln!(err, "  partition {partition}: offsets {}..{}", from.0, to.0)?;
                }
            }
        }
        out.flush()?;
        Ok(())
    };
    let written: Result<(), ReplayCliError> = report.await;
    written.map_err(|cause| ReplayCliError::Unreported {
        id,
        done: "was created",
        cause: Box::new(cause),
    })
}

/// What a start would replay, and where to.
fn preview_text(
    deps: Deps<'_>,
    config: &Path,
    pipeline: &str,
    request: &StartRequest,
    preview: &Preview,
) -> String {
    let mut s = String::new();
    let entry = deps
        .catalog
        .pipelines
        .iter()
        .find(|p| p.description.id == pipeline);
    let destination = entry.and_then(|p| match &request.target {
        None => Some(format!(
            "the pipeline's own sink ({}, {})",
            p.description.sink_kind, p.description.delivery
        )),
        Some(name) => p
            .replay_targets
            .get(name)
            .map(|t| format!("replay target {name} ({}, {})", t.kind, t.delivery)),
    });
    let _ = writeln!(s, "pipeline: {pipeline}");
    // A running instance may have another config than the one read here.
    let _ = writeln!(
        s,
        "destination: {}, as configured in {}",
        destination.unwrap_or_default(),
        config.display()
    );
    if let Some(routed) = preview.routed() {
        let _ = writeln!(s, "warning: {routed}");
    }
    let selection = match &request.since {
        Some(since) => format!(
            "appended since {since} until {}",
            request.until.as_deref().unwrap_or("now")
        ),
        None => "offset ranges".to_owned(),
    };
    let _ = writeln!(s, "selection: {selection}");
    let _ = writeln!(s, "tables: {}", list_or(&request.tables, "every table"));
    let keys = match request.keys.len() {
        0 => "every key".to_owned(),
        n => format!("{n} (not shown)"),
    };
    let _ = writeln!(s, "keys: {keys}");
    if let Some(rate) = request.rate {
        let _ = writeln!(s, "rate: {rate} changes per second");
    }
    for r in &preview.ranges {
        let _ = writeln!(
            s,
            "partition {}: offsets {}..{} ({} entries)",
            r.partition,
            r.from.0,
            r.to.0,
            r.to.0.saturating_sub(r.from.0)
        );
    }
    let _ = writeln!(
        s,
        "up to {} entries, before the table, key and pipeline filters",
        preview.max_entries
    );
    let open_end = match &request.since {
        Some(_) => request.until.is_none(),
        None => request.ranges.iter().any(|r| r.to.is_none()),
    };
    if open_end {
        let _ = writeln!(s, "An open end is taken again when the replay starts.");
    }
    if request.from_log_start {
        let _ = writeln!(s, "A trim before it starts can move a range's start up.");
    }
    s
}

fn list_or(items: &[String], none: &str) -> String {
    match items.is_empty() {
        true => none.to_owned(),
        false => items.join(", "),
    }
}

/// The API's view of a replay as a caller without `data:read` gets it, but with the message of
/// its failure: the keys are never printed.
fn shown_view(replay: Replay, progress: ops::Progress) -> walle_api::dto::ReplayView {
    let mut view = view(replay, progress, true);
    // Without a count the value only says that the stored keys do not decode.
    if view.key_count.is_some() {
        view.keys = None;
    }
    view
}

async fn list(
    env: Env<'_>,
    pipeline: Option<String>,
    state: Vec<StateArg>,
    json: bool,
    out: &mut dyn Write,
) -> Result<(), ReplayCliError> {
    let Env { deps, config, .. } = env;
    if let Some(id) = &pipeline
        && !deps
            .catalog
            .pipelines
            .iter()
            .any(|p| p.description.id == *id)
    {
        return Err(refused(OpError::UnknownPipeline(id.clone()), id, config));
    }
    let states: Vec<ReplayState> = state.into_iter().map(Into::into).collect();
    let mut replays = deps.replays.list(pipeline.as_deref(), &states).await?;
    replays.reverse();
    let read = ops::progress(deps, replays)
        .await
        .map_err(|e| refused(e, "", config))?;
    // One can have ended since it was listed, and is returned as it ended.
    let read = read
        .into_iter()
        .filter(|(replay, _)| states.is_empty() || states.contains(&replay.state));
    if json {
        let views: Vec<_> = read.map(|(r, p)| shown_view(r, p)).collect();
        serde_json::to_writer(&mut *out, &views)?;
        writeln!(out)?;
        return Ok(());
    }
    for (replay, progress) in read {
        write!(
            out,
            "{}\t{}\t{}\t{}\t{}\t{}",
            replay.id,
            replay.pipeline,
            replay.state,
            replay.target.as_deref().unwrap_or("-"),
            count(&replay, replay.counters.delivered),
            number(progress.entries_left),
        )?;
        if !progress.routed_by.is_empty() {
            write!(out, "\trouted by: {}", progress.routed_by.join(", "))?;
        }
        if let Some(waiting) = &progress.waiting {
            write!(out, "\twaiting: {}", waiting.reason)?;
        }
        if let Some(warning) = ops::warning(&replay, &progress) {
            write!(out, "\twarning: {warning}")?;
        }
        writeln!(out)?;
    }
    Ok(())
}

/// `n`, one of `replay`'s counts. An ended replay whose last run has not told all did at least that.
fn count(replay: &Replay, n: u64) -> String {
    match replay.state.is_terminal() && !replay.counts_final() {
        true => format!("at least {n}"),
        false => n.to_string(),
    }
}

fn number(n: Option<u64>) -> String {
    n.map_or_else(|| "unknown".to_owned(), |n| n.to_string())
}

fn rfc3339(micros: i64) -> String {
    let micros = u64::try_from(micros).unwrap_or_default();
    humantime::format_rfc3339_micros(UNIX_EPOCH + Duration::from_micros(micros)).to_string()
}

async fn status(
    env: Env<'_>,
    id: &str,
    json: bool,
    out: &mut dyn Write,
) -> Result<(), ReplayCliError> {
    let Env { deps, config, .. } = env;
    let fail = |e| refused(e, "", config);
    let replay = ops::find(deps.replays, id).await.map_err(fail)?;
    let read = ops::progress(deps, vec![replay]).await.map_err(fail)?;
    for (replay, progress) in read {
        if json {
            serde_json::to_writer(&mut *out, &shown_view(replay, progress))?;
            writeln!(out)?;
        } else {
            out.write_all(describe(&replay, &progress).as_bytes())?;
        }
    }
    Ok(())
}

/// Everything the API's detail shows, the keys counted instead of shown.
fn describe(r: &Replay, p: &ops::Progress) -> String {
    let mut s = String::new();
    let mut line = |key: &str, value: String| {
        let _ = writeln!(s, "{key}: {value}");
    };
    line("id", r.id.to_string());
    line("pipeline", r.pipeline.clone());
    line("source", r.namespace.to_string());
    line(
        "target",
        r.target
            .clone()
            .unwrap_or_else(|| "the pipeline's own sink".to_owned()),
    );
    line(
        "delivery",
        p.delivery.clone().unwrap_or_else(|| "unknown".to_owned()),
    );
    if let Some(routed) = ops::routed(&p.routed_by) {
        line("routed", routed);
    }
    line("state", r.state.to_string());
    if let Some(waiting) = &p.waiting {
        let attempts = match waiting.attempts {
            None => String::new(),
            Some(1) => ", 1 attempt".to_owned(),
            Some(n) => format!(", {n} attempts"),
        };
        let since = rfc3339(waiting.since);
        line(
            "waiting",
            format!("{} (since {since}{attempts})", waiting.message()),
        );
    }
    line(
        "selection",
        match r.selection {
            Selection::Time { since, until } => {
                format!("appended since {} until {}", rfc3339(since), rfc3339(until))
            }
            Selection::Offsets => "offset ranges".to_owned(),
        },
    );
    line("tables", list_or(&r.tables, "every table"));
    line(
        "keys",
        match &r.keys {
            Ok(keys) if keys.is_empty() => "every key".to_owned(),
            Ok(keys) => format!("{} (not shown)", keys.len()),
            Err(error) => error.to_string(),
        },
    );
    line(
        "rate",
        r.rate
            .map_or_else(|| "no limit".to_owned(), |n| format!("{n} per second")),
    );
    line("delivered", count(r, r.counters.delivered));
    line("filtered", count(r, r.counters.filtered));
    line("skipped", count(r, r.counters.skipped));
    line("undelivered", r.undelivered_changes().to_string());
    for u in &r.undelivered {
        line(
            &format!("undelivered in partition {}", u.partition),
            format!(
                "offsets {}..{}, {} {}",
                u.from.0,
                u.to.0,
                u.changes,
                if u.changes == 1 { "change" } else { "changes" }
            ),
        );
    }
    line("entries left", number(p.entries_left));
    line("held entries", number(p.held.map(|h| h.entries)));
    line("held bytes", number(p.held.map(|h| h.bytes)));
    for range in &p.ranges {
        line(
            &format!("partition {}", range.partition),
            format!(
                "offsets {}..{}, cursor {}",
                range.from.0,
                range.to.0,
                number(range.cursor.map(|c| c.0))
            ),
        );
    }
    if let Some(failure) = &r.failure {
        let (message, partition, offset) = failure.to_columns();
        let at = match (partition, offset) {
            (Some(partition), Some(offset)) => {
                format!(" (partition {partition}, offset {})", offset.0)
            }
            _ => String::new(),
        };
        line("error", format!("{message}{at}"));
    }
    if let Some(warning) = ops::warning(r, p) {
        line("warning", warning);
    }
    if let Some(next) = r.next_step() {
        line("next step", next);
    }
    line("epoch", r.epoch.to_string());
    if let Some(by) = &r.created_by {
        line("created by", by.clone());
    }
    line("created", rfc3339(r.created_at));
    line("updated", rfc3339(r.updated_at));
    if let Some(finished) = r.finished_at {
        line("finished", rfc3339(finished));
    }
    s
}

async fn cancel(env: Env<'_>, id: &str, yes: bool, io: Io<'_>) -> Result<(), ReplayCliError> {
    let Env {
        deps,
        audit,
        actor,
        config,
    } = env;
    let Io {
        input,
        interactive,
        out,
        ..
    } = io;
    let fail = |e| refused(e, "", config);
    let replay = ops::find(deps.replays, id).await.map_err(fail)?;
    // Only an open one is asked about; the others are the operation's to report, on record.
    if !replay.state.is_terminal() && !yes {
        writeln!(
            out,
            "{}\t{}\t{}: {} delivered so far; delivered changes stay delivered",
            replay.id, replay.pipeline, replay.state, replay.counters.delivered
        )?;
        confirm("Cancel this replay?", "cancel", interactive, input, out)?;
    }
    let line = match ops::cancel_audited(deps, audit, actor, id).await {
        Ok(Cancelled::Now(replay)) => format!(
            "{}\tcancelled now, {} delivered",
            replay.id,
            count(&replay, replay.counters.delivered)
        ),
        Ok(Cancelled::Already(replay)) => format!("{}\talready cancelled", replay.id),
        Err(OpError::Finished(state)) => return Err(ReplayCliError::Ended(state)),
        Err(e) => return Err(fail(e)),
    };
    writeln!(out, "{line}")
        .and_then(|()| out.flush())
        .map_err(|cause| ReplayCliError::Unreported {
            id: id.to_owned(),
            done: "is cancelled",
            cause: Box::new(cause.into()),
        })
}

#[cfg(test)]
mod tests;
