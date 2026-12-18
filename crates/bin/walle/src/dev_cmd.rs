//! `walle dev`: the developer loop on a workstation (plan 16d, D4). `run` runs the **edited**
//! config's transform chain (selection, filter, enrichment, built-ins, Python functions and
//! route) against the newest changes the log still retains for a pipeline, delivering nothing;
//! `export` writes those changes as JSON Lines for the Python SDK's pytest harness (D8).
//!
//! Both read the log and the schema registry read-only, and the pipeline's sources read-only (its
//! enrichment queries, and the catalog its functions are typed from). Like `walle log`, they
//! never migrate: `main` refuses a system DB that is not current before
//! [`connect_and_run_dev`] runs. [`run_dev`] works against any [`LogStore`] and
//! [`SchemaRegistry`], so it is testable without a database.
//!
//! The samples are read as the API's dry run reads them ([`samples::latest_with`]); with fewer
//! than `--last`, the command waits for new changes up to `--wait` by polling the log
//! ([`PollWaiter`]). `run` prints the newest first and exits 0 whatever the outcomes: findings
//! are not failures. `export` writes the oldest first, the order the pipeline reads them in, and
//! exits [`PARTIAL_EXIT`] when a change could not be staged, unless `--allow-partial` (ruling P9).
//! An export with nothing to write writes nothing, leaving `--out` as it was, and exits
//! [`EMPTY_EXIT`] (ruling P16).

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use walle_api::ops::backfill::parse_table;
use walle_api::ops::samples::{self, PollWaiter, SCAN_BOUND, SampleQuery, Samples};
use walle_api::routes::devloop::{
    DryRunOutcome, DryRunResponse, EMPTY_LOG_HINT, dry_run_response, empty_export_hint,
    export_op_check,
};
use walle_api::routes::tail::op_name;
use walle_core::log::{LogError, LogStore};
use walle_core::payload::ChangeV1;
use walle_core::schema::{SchemaError, SchemaRegistry};
use walle_core::{Change, Op, PythonStep, SourceId};
use walle_transform::Transform;
use walle_worker::SchemaCache;
use walle_worker::chain::Chain;

use crate::config::Config;
use crate::run::{RunError, build_transform, devloop_chain, devloop_enricher};
use crate::system::{PoolRole, Purpose, SystemDb};

/// The most samples one command takes (D10).
pub const MAX_LAST: u32 = 10_000;

/// The longest `--wait` (D3).
pub const MAX_WAIT: Duration = Duration::from_secs(600);

/// The exit code of an export that left changes out (ruling P9).
pub const PARTIAL_EXIT: u8 = 3;

/// The exit code of an export with nothing to write (ruling P16).
pub const EMPTY_EXIT: u8 = 4;

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct DevArgs {
    #[command(subcommand)]
    pub action: DevAction,
}

#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum DevAction {
    /// Run this config's transforms, enrichment and Python functions on the newest changes the
    /// log retains for a pipeline, newest first, and print how each would leave the transform.
    /// Delivers nothing; exits 0 whatever the outcomes.
    Run {
        #[command(flatten)]
        samples: SampleArgs,
        /// Most samples, 1 to 10000.
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..=i64::from(MAX_LAST)))]
        last: u32,
        /// Print the result as JSON, in the shape of `POST /api/v1/pipelines/{pipeline}/dry-run`.
        #[arg(long)]
        json: bool,
    },
    /// Write the newest changes the log retains for a pipeline as JSON Lines, oldest first: one
    /// payload v1 change per line, as the pipeline's Python functions receive it (the input of
    /// `walle.testing.load_changes`). A change that fails or would retry before the functions is
    /// left out; then the command warns on stderr and exits 3 unless `--allow-partial`. With
    /// nothing to export it writes nothing (`--out` is left as it was), says why on stderr and
    /// exits 4. Exit 4 (nothing written) takes precedence over 3 (changes left out), and
    /// `--allow-partial` does not change 4. Only row changes (insert, update, delete, read) are sampled and exported, so
    /// `--last` counts them; `--op truncate` or `--op message` is an error.
    Export {
        #[command(flatten)]
        samples: SampleArgs,
        /// Most samples, 1 to 10000.
        #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=i64::from(MAX_LAST)))]
        last: u32,
        /// Where to write: a file, or `-` for stdout.
        #[arg(long, default_value = "-")]
        out: PathBuf,
        /// Exit 0 even when changes were left out (the warning is still printed).
        #[arg(long)]
        allow_partial: bool,
    },
}

/// Which changes to sample.
#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct SampleArgs {
    /// The pipeline's id in the config.
    #[arg(long)]
    pub pipeline: String,
    /// Only changes of this table, as `schema.table`.
    #[arg(long, value_parser = table_arg)]
    pub table: Option<(String, String)>,
    /// Only changes with this op: `insert`, `update`, `delete`, `truncate`, `message` or `read`
    /// (a backfill row).
    #[arg(long, value_parser = op_name)]
    pub op: Option<Op>,
    /// How long to wait for new changes when the log retains fewer than asked for, at most 10m.
    #[arg(long, default_value = "10s", value_parser = wait_arg)]
    pub wait: Duration,
}

fn table_arg(text: &str) -> Result<(String, String), String> {
    parse_table(text)
        .map(|(ns, t)| (ns.to_owned(), t.to_owned()))
        .map_err(|e| e.to_string())
}

fn wait_arg(text: &str) -> Result<Duration, String> {
    let wait = humantime::parse_duration(text).map_err(|e| e.to_string())?;
    if wait > MAX_WAIT {
        return Err(format!("at most {}", humantime::format_duration(MAX_WAIT)));
    }
    Ok(wait)
}

impl DevAction {
    /// An export refuses a truncate or a message `--op`, as the API does (P14).
    fn check_op(&self) -> Result<(), DevCmdError> {
        match self {
            Self::Export { samples, .. } => {
                export_op_check(samples.op).map_err(DevCmdError::ExportOp)
            }
            Self::Run { .. } => Ok(()),
        }
    }

    fn samples(&self) -> &SampleArgs {
        match self {
            Self::Run { samples, .. } | Self::Export { samples, .. } => samples,
        }
    }

    fn query(&self) -> SampleQuery {
        let (args, last) = match self {
            Self::Run { samples, last, .. } | Self::Export { samples, last, .. } => {
                (samples, *last)
            }
        };
        SampleQuery {
            limit: last as usize,
            table: args.table.clone(),
            op: args.op,
            rows_only: matches!(self, Self::Export { .. }),
            wait: args.wait,
            scan: SCAN_BOUND,
        }
    }
}

/// How a command that ran ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DevOutcome {
    Done,
    /// An export left changes out without `--allow-partial`: exit [`PARTIAL_EXIT`].
    Partial,
    /// An export had nothing to write, and wrote nothing: exit [`EMPTY_EXIT`].
    Empty,
}

impl DevOutcome {
    /// The process's exit code.
    pub fn exit_code(self) -> i32 {
        match self {
            Self::Done => 0,
            Self::Partial => i32::from(PARTIAL_EXIT),
            Self::Empty => i32::from(EMPTY_EXIT),
        }
    }
}

/// What the log holds for a pipeline's source.
pub enum DevLog {
    /// The source's view of the log.
    Open(Arc<dyn LogStore>),
    /// No walle process has started the log: nothing to sample.
    NotStarted,
    /// The log started, but the source has no namespace in it: nothing to sample.
    NoNamespace,
}

#[derive(Debug, thiserror::Error)]
pub enum DevCmdError {
    #[error("no pipeline {0:?} in the config")]
    UnknownPipeline(String),
    #[error("{0}")]
    ExportOp(String),
    #[error("cannot load the pipeline's python functions: {0}")]
    Python(String),
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Schemas(#[from] SchemaError),
    #[error("cannot reach the system DB: {0}")]
    Connect(#[from] sqlx::Error),
    #[error(transparent)]
    System(#[from] RunError),
    #[error("cannot write output: {0}")]
    Io(#[from] std::io::Error),
    #[error("cannot encode output: {0}")]
    Json(#[from] serde_json::Error),
}

/// A pipeline as `walle dev` runs it: its source, its compiled transform and its dry-run chain.
pub struct DevPipeline {
    pub id: String,
    pub source: SourceId,
    pub transform: Arc<Transform>,
    pub chain: Chain,
}

impl DevPipeline {
    /// `id`'s pipeline from `config` (the edited one: D4), with the dev loop's own enricher
    /// (lazy, at most two connections per enrichment database) and Python `step`.
    pub fn build(
        config: &Config,
        id: &str,
        step: Option<Arc<dyn PythonStep>>,
    ) -> Result<Self, DevCmdError> {
        let pipeline = config
            .pipelines
            .iter()
            .find(|p| p.id == id)
            .ok_or_else(|| DevCmdError::UnknownPipeline(id.to_owned()))?;
        let transform = build_transform(&crate::registry::default_sink_registry(), pipeline)?;
        // No telemetry in a command: the chain's stuck-calls gauge goes nowhere.
        let meter = noop_meter();
        let chain = devloop_chain(
            config,
            pipeline,
            Arc::clone(&transform),
            devloop_enricher(config).as_ref(),
            step,
            &meter,
        );
        Ok(Self {
            id: pipeline.id.clone(),
            source: SourceId(pipeline.source.clone()),
            transform,
            chain,
        })
    }
}

fn noop_meter() -> opentelemetry::metrics::Meter {
    use opentelemetry::metrics::MeterProvider as _;
    opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle")
}

/// Connect to the config's system DB and run `action` against it. Warnings go to `warn`.
pub async fn connect_and_run_dev(
    config: &Config,
    action: DevAction,
    out: &mut dyn Write,
    warn: &mut dyn Write,
) -> Result<DevOutcome, DevCmdError> {
    let id = action.samples().pipeline.clone();
    if !config.pipelines.iter().any(|p| p.id == id) {
        return Err(DevCmdError::UnknownPipeline(id));
    }
    action.check_op()?;
    let system = SystemDb::connect(config, Purpose::Cli).await?;
    // Closed on every path, the error ones included.
    let outcome = connected(config, &system, &id, action, out, warn).await;
    system.close().await;
    outcome
}

/// [`connect_and_run_dev`] on `system`, connected.
async fn connected(
    config: &Config,
    system: &SystemDb,
    id: &str,
    action: DevAction,
    out: &mut dyn Write,
    warn: &mut dyn Write,
) -> Result<DevOutcome, DevCmdError> {
    let registry = system.schemas(PoolRole::Api).await?;
    let step = load_step(config, registry.as_ref(), id).await?;
    let pipeline = DevPipeline::build(config, id, step)?;
    // Opening the log, or a namespace, would create it: a log that never started, or a source
    // that never wrote to it, holds no samples.
    let log = match system.log_started(PoolRole::Api).await? {
        false => DevLog::NotStarted,
        true => {
            let namespaces = system.log_namespaces(PoolRole::Api).await?;
            let exists = namespaces
                .namespaces()
                .await?
                .iter()
                .any(|n| n.id == pipeline.source.0);
            match exists {
                true => DevLog::Open(namespaces.open(&pipeline.source).await?),
                false => DevLog::NoNamespace,
            }
        }
    };
    run_dev(action, log, registry, &pipeline, out, warn).await
}

/// The pipeline's Python step, loaded as `walle run` loads it.
#[cfg(feature = "python")]
async fn load_step(
    config: &Config,
    registry: &dyn SchemaRegistry,
    id: &str,
) -> Result<Option<Arc<dyn PythonStep>>, DevCmdError> {
    crate::python::load_one(config, registry, &noop_meter(), id)
        .await
        .map_err(DevCmdError::Python)
}

/// Without the `python` feature no pipeline can have functions (config validation, 16c).
#[cfg(not(feature = "python"))]
async fn load_step(
    _config: &Config,
    _registry: &dyn SchemaRegistry,
    _id: &str,
) -> Result<Option<Arc<dyn PythonStep>>, DevCmdError> {
    Ok(None)
}

/// Run `action` on `pipeline`, reading `log` and resolving schemas through `registry`. Results go to `out` (an export's
/// lines to `--out`), warnings to `warn`.
pub async fn run_dev(
    action: DevAction,
    log: DevLog,
    registry: Arc<dyn SchemaRegistry>,
    pipeline: &DevPipeline,
    out: &mut dyn Write,
    warn: &mut dyn Write,
) -> Result<DevOutcome, DevCmdError> {
    action.check_op()?;
    // What to do about an empty log: keep changes, or run the source first.
    let hint = match &log {
        DevLog::NoNamespace => no_namespace_hint(&pipeline.source),
        _ => EMPTY_LOG_HINT.to_owned(),
    };
    let samples = match &log {
        DevLog::NotStarted | DevLog::NoNamespace => Samples::default(),
        DevLog::Open(log) => {
            let mut waiter = PollWaiter::new(Arc::clone(log));
            samples::latest_with(
                log,
                &SchemaCache::new(registry),
                &pipeline.source,
                &pipeline.id,
                &pipeline.transform,
                &action.query(),
                &mut waiter,
            )
            .await?
        }
    };
    match action {
        DevAction::Run { json, .. } => {
            let changes: Vec<Change> = samples.items.iter().map(|s| s.change.clone()).collect();
            let trials = pipeline.chain.try_changes(changes).await;
            let mut response = dry_run_response(&samples, trials)?;
            if response.hint.is_some() {
                response.hint = Some(hint);
            }
            if json {
                serde_json::to_writer_pretty(&mut *out, &response)?;
                writeln!(out)?;
            } else {
                write_run(out, &response)?;
            }
            Ok(DevOutcome::Done)
        }
        DevAction::Export {
            out: path,
            allow_partial,
            ..
        } => {
            // Oldest first, the order the pipeline reads them in.
            let sampled = samples.items.len();
            let scanned = samples.scanned;
            let changes: Vec<Change> = samples.items.into_iter().rev().map(|s| s.change).collect();
            let staged = pipeline.chain.staged(changes).await;
            if let Some(first) = staged.skipped.first() {
                let n = staged.skipped.len();
                let changes = if n == 1 { "change" } else { "changes" };
                writeln!(warn, "{n} {changes} skipped: {}", first.reason)?;
            }
            // Nothing to write: an empty file must not replace a fixture (P16).
            if staged.changes.is_empty() {
                writeln!(warn, "{}", empty_export_hint(sampled, scanned, &hint))?;
                writeln!(
                    warn,
                    "nothing to export (exit {EMPTY_EXIT}); nothing was written"
                )?;
                return Ok(DevOutcome::Empty);
            }
            if path.as_os_str() == "-" {
                write_lines(out, &staged.changes)?;
            } else {
                let mut file = std::io::BufWriter::new(std::fs::File::create(&path)?);
                write_lines(&mut file, &staged.changes)?;
                file.into_inner().map_err(|e| e.into_error())?.sync_all()?;
            }
            if staged.skipped.is_empty() || allow_partial {
                return Ok(DevOutcome::Done);
            }
            writeln!(
                warn,
                "the export is partial (exit {PARTIAL_EXIT}); pass --allow-partial to accept it"
            )?;
            Ok(DevOutcome::Partial)
        }
    }
}

/// Why the log holds nothing for `source`: it has no namespace in it.
fn no_namespace_hint(source: &SourceId) -> String {
    format!(
        "source {} has no log namespace yet (no walle process has run it on this system DB, or \
         the source id changed)",
        source.0
    )
}

/// `changes` in payload v1, one per line.
fn write_lines(out: &mut dyn Write, changes: &[Change]) -> Result<(), DevCmdError> {
    for change in changes {
        serde_json::to_writer(&mut *out, &ChangeV1::new(change))?;
        writeln!(out)?;
    }
    out.flush()?;
    Ok(())
}

/// A dry run as text: a summary, then per sample its place in the log, the change as the
/// functions receive it, and its outcome.
fn write_run(out: &mut dyn Write, response: &DryRunResponse) -> Result<(), DevCmdError> {
    writeln!(
        out,
        "{} samples, newest first ({} in the log, {} arrived while waiting; {} log entries read)",
        response.samples.len(),
        response.from_log,
        response.waited,
        response.scanned
    )?;
    if let Some(hint) = &response.hint {
        writeln!(out, "hint: {hint}")?;
    }
    for sample in &response.samples {
        writeln!(out)?;
        writeln!(
            out,
            "partition {} offset {}",
            sample.partition, sample.offset
        )?;
        if sample.staged.is_empty() {
            writeln!(out, "  staged: none")?;
        }
        for staged in &sample.staged {
            writeln!(out, "  staged: {staged}")?;
        }
        match &sample.outcome {
            DryRunOutcome::Delivered { outputs } => {
                let n = outputs.len();
                let outputs_word = if n == 1 { "output" } else { "outputs" };
                writeln!(out, "  delivered: {n} {outputs_word}")?;
                for output in outputs {
                    writeln!(out, "    output: {}", output.change)?;
                    if let Some(route) = &output.route {
                        writeln!(out, "    route: {route}")?;
                    }
                }
            }
            DryRunOutcome::Filtered { reason } => writeln!(out, "  filtered: {reason}")?,
            DryRunOutcome::Failed { stage, message } => {
                writeln!(out, "  failed at {stage}: {message}")?;
            }
            DryRunOutcome::WouldRetry { reason } => writeln!(out, "  would retry: {reason}")?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;
    use walle_core::log::WriterLease;
    use walle_core::schema::{Column, NewSchema};
    use walle_core::{EnrichError, EnrichErrorKind, Enricher, Position, Row, Txn, Value};
    use walle_testkit::{MemoryEnricher, MemoryLog, MemorySchemaRegistry};

    use super::*;
    use crate::cli::{Cli, Command};

    /// Pipeline `p` on source `s`, with `fields` added; nothing is ever reached.
    fn config(fields: &str) -> Config {
        let yaml = format!(
            "system_db: \"sqlite:///nonexistent/walle.db\"
sources:
  - {{ id: s, kind: postgres, connection: 'postgres://r@127.0.0.1:1/app', publication: p }}
pipelines:
  - id: p
    source: s
    sink: {{ kind: stdout }}
{fields}"
        );
        Config::parse_with_env(&yaml, |_| None).unwrap()
    }

    /// A registry with `public.t (id int8 key, note text)` of source `s`.
    async fn registry() -> Arc<dyn SchemaRegistry> {
        let registry: Arc<dyn SchemaRegistry> = Arc::new(MemorySchemaRegistry::new());
        register(registry.as_ref()).await;
        registry
    }

    /// Registers `public.t (id int8 key, note text)` of source `s` in `registry`.
    async fn register(registry: &dyn SchemaRegistry) {
        let col = |name: &str, type_name: &str, key: Option<u16>| Column {
            name: name.into(),
            type_name: type_name.into(),
            nullable: key.is_none(),
            key_ordinal: key,
            source: serde_json::json!({}),
        };
        registry
            .register(NewSchema {
                source_id: SourceId::from("s"),
                namespace: "public".into(),
                table: "t".into(),
                columns: vec![col("id", "int8", Some(1)), col("note", "text", None)],
                first_position: Position::postgres(1, 0),
            })
            .await
            .unwrap();
    }

    /// An insert of `public.t` row `id`, committed at `id`.
    fn row(id: i64) -> Change {
        let mut change = walle_testkit::change("s", id as u64, id);
        change.after = Some(Row(vec![
            Value::Int(id),
            Value::Text(format!("secret-{id}")),
        ]));
        change.txn = Some(Txn {
            id: id as u64,
            commit_ts: id,
            seq: 0,
            last: true,
        });
        change
    }

    /// A one-partition log holding `ids`' rows, in order.
    async fn log(ids: &[i64]) -> Arc<dyn LogStore> {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        let lease = WriterLease {
            writer: "test".into(),
            epoch: 1,
        };
        log.append(&lease, 0, ids.iter().map(|&id| row(id)).collect())
            .await
            .unwrap();
        log
    }

    fn action(args: &[&str]) -> DevAction {
        let cli = Cli::try_parse_from(["walle", "dev"].iter().chain(args)).unwrap();
        let Some(Command::Dev(DevArgs { action })) = cli.command else {
            panic!("not a dev command");
        };
        action
    }

    /// Runs `args` on `pipeline` against `log`: (outcome, stdout, stderr).
    async fn dev(
        args: &[&str],
        log: DevLog,
        pipeline: &DevPipeline,
    ) -> (DevOutcome, String, String) {
        let (mut out, mut warn) = (Vec::new(), Vec::new());
        let outcome = run_dev(
            action(args),
            log,
            registry().await,
            pipeline,
            &mut out,
            &mut warn,
        )
        .await
        .unwrap();
        (
            outcome,
            String::from_utf8(out).unwrap(),
            String::from_utf8(warn).unwrap(),
        )
    }

    /// `config`'s pipeline `p` with `enricher` in place of the dev loop's Postgres one.
    fn with_enricher(config: &Config, enricher: Arc<dyn Enricher>) -> DevPipeline {
        let mut pipeline = DevPipeline::build(config, "p", None).unwrap();
        pipeline.chain = devloop_chain(
            config,
            &config.pipelines[0],
            Arc::clone(&pipeline.transform),
            Some(&enricher),
            None,
            &noop_meter(),
        );
        pipeline
    }

    const RUN: &[&str] = &["run", "--pipeline", "p", "--wait", "0s"];

    /// An export of a truncate or a message is refused with the API's text; a run takes them.
    #[tokio::test]
    async fn dev_export_refuses_non_row_ops() {
        let config = config("");
        let pipeline = DevPipeline::build(&config, "p", None).unwrap();
        for op in ["truncate", "message"] {
            let (mut out, mut warn) = (Vec::new(), Vec::new());
            let error = run_dev(
                action(&["export", "--pipeline", "p", "--wait", "0s", "--op", op]),
                DevLog::NotStarted,
                registry().await,
                &pipeline,
                &mut out,
                &mut warn,
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("row changes only"), "{error}");
            assert!(out.is_empty());
            // Before connecting (M9): this config's system DB does not exist.
            let error = connect_and_run_dev(
                &config,
                action(&["export", "--pipeline", "p", "--op", op]),
                &mut out,
                &mut warn,
            )
            .await
            .unwrap_err();
            assert!(matches!(error, DevCmdError::ExportOp(_)), "{error}");
        }
        let (outcome, _, _) = dev(
            &["run", "--pipeline", "p", "--wait", "0s", "--op", "truncate"],
            DevLog::NotStarted,
            &pipeline,
        )
        .await;
        assert_eq!(outcome, DevOutcome::Done);
    }

    #[test]
    fn dev_exit_codes() {
        assert_eq!(DevOutcome::Done.exit_code(), 0);
        assert_eq!(DevOutcome::Partial.exit_code(), 3);
        assert_eq!(DevOutcome::Empty.exit_code(), 4);
    }

    /// Ruling P16: an export with nothing to write leaves `--out` as it was (an empty file must
    /// not replace a fixture), says why on stderr and ends empty (exit 4).
    #[tokio::test]
    async fn dev_export_empty_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path().join("changes.jsonl");
        std::fs::write(&fixture, "kept\n").unwrap();
        let path = fixture.to_str().unwrap();
        let export = ["export", "--pipeline", "p", "--wait", "0s", "--out", path];
        let pipeline = DevPipeline::build(&config(""), "p", None).unwrap();
        let (outcome, out, warn) = dev(&export, DevLog::NotStarted, &pipeline).await;
        assert_eq!((outcome, out.as_str()), (DevOutcome::Empty, ""));
        assert_eq!(
            warn,
            format!("{EMPTY_LOG_HINT}\nnothing to export (exit 4); nothing was written\n")
        );
        assert_eq!(std::fs::read_to_string(&fixture).unwrap(), "kept\n");

        // Samples that were all filtered before step 5: the same, with its own hint.
        let filtered =
            DevPipeline::build(&config("    filter: \"after.id > 9\"\n"), "p", None).unwrap();
        let (outcome, _, warn) = dev(&export, DevLog::Open(log(&[1, 2]).await), &filtered).await;
        assert_eq!(outcome, DevOutcome::Empty);
        assert!(
            warn.starts_with("none of the 2 changes sampled reached the Python functions"),
            "{warn}"
        );
        assert_eq!(std::fs::read_to_string(&fixture).unwrap(), "kept\n");
    }

    /// M4: `--last` counts the row changes an export can hold: truncates and messages between
    /// them are passed over, not sampled.
    #[tokio::test]
    async fn dev_export_last_counts_row_changes() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        let op = |id, op| {
            let mut change = row(id);
            change.op = op;
            change
        };
        let lease = WriterLease {
            writer: "test".into(),
            epoch: 1,
        };
        let changes = vec![
            op(1, Op::Insert),
            op(2, Op::Truncate),
            op(3, Op::Update),
            op(4, Op::Truncate),
            op(5, Op::Message),
        ];
        log.append(&lease, 0, changes).await.unwrap();
        let pipeline = DevPipeline::build(&config(""), "p", None).unwrap();
        let export = ["export", "--pipeline", "p", "--wait", "0s", "--last", "2"];
        let (outcome, out, _) = dev(&export, DevLog::Open(log), &pipeline).await;
        assert_eq!(outcome, DevOutcome::Done);
        let ops: Vec<String> = out
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["op"].to_string())
            .collect();
        assert_eq!(ops, ["\"insert\"", "\"update\""]);
    }

    #[test]
    fn dev_cli_parses() {
        assert_eq!(
            action(&["run", "--pipeline", "p"]),
            DevAction::Run {
                samples: SampleArgs {
                    pipeline: "p".into(),
                    table: None,
                    op: None,
                    wait: Duration::from_secs(10),
                },
                last: 20,
                json: false,
            }
        );
        assert_eq!(
            action(&[
                "run",
                "--pipeline",
                "p",
                "--last",
                "10000",
                "--table",
                "public.t",
                "--op",
                "read",
                "--wait",
                "10m",
                "--json",
            ]),
            DevAction::Run {
                samples: SampleArgs {
                    pipeline: "p".into(),
                    table: Some(("public".into(), "t".into())),
                    op: Some(Op::Read),
                    wait: MAX_WAIT,
                },
                last: 10_000,
                json: true,
            }
        );
        assert_eq!(
            action(&["export", "--pipeline", "p"]),
            DevAction::Export {
                samples: SampleArgs {
                    pipeline: "p".into(),
                    table: None,
                    op: None,
                    wait: Duration::from_secs(10),
                },
                last: 100,
                out: PathBuf::from("-"),
                allow_partial: false,
            }
        );
        let DevAction::Export {
            out, allow_partial, ..
        } = action(&[
            "export",
            "--pipeline",
            "p",
            "--out",
            "changes.jsonl",
            "--allow-partial",
        ])
        else {
            panic!("export");
        };
        assert_eq!(out, PathBuf::from("changes.jsonl"));
        assert!(allow_partial);
        // The API's op names, parsed by the API's own parser.
        for (name, op) in [
            ("insert", Op::Insert),
            ("update", Op::Update),
            ("delete", Op::Delete),
            ("truncate", Op::Truncate),
            ("message", Op::Message),
            ("read", Op::Read),
        ] {
            let parsed = action(&["run", "--pipeline", "p", "--op", name]);
            assert_eq!(parsed.samples().op, Some(op), "{name}");
        }
        for bad in [
            &["run"][..],
            &["run", "--pipeline", "p", "--last", "0"],
            &["run", "--pipeline", "p", "--last", "10001"],
            &["export", "--pipeline", "p", "--wait", "601s"],
            &["run", "--pipeline", "p", "--table", "t"],
            &["run", "--pipeline", "p", "--op", "upsert"],
            &["run", "--pipeline", "p", "--out", "x"],
        ] {
            let args = ["walle", "dev"].iter().chain(bad);
            assert!(Cli::try_parse_from(args).is_err(), "{bad:?}");
        }
    }

    /// Each sample shows its place in the log, the change as the functions receive it and its
    /// outcome, newest first: delivered, filtered, or failed at its stage.
    #[tokio::test]
    async fn dev_run_prints_each_outcome() {
        // 1 is filtered, 2 delivered, 3 fails the filter (division by zero).
        let config = config("    filter: \"after.id != 1 && 100 / (after.id - 3) > -1000\"\n");
        let pipeline = DevPipeline::build(&config, "p", None).unwrap();
        let (outcome, out, warn) = dev(RUN, DevLog::Open(log(&[1, 2, 3]).await), &pipeline).await;
        assert_eq!(outcome, DevOutcome::Done);
        assert_eq!(warn, "");
        let blocks: Vec<&str> = out.split("\n\n").collect();
        assert_eq!(blocks.len(), 4, "{out}");
        assert_eq!(
            blocks[0],
            "3 samples, newest first (3 in the log, 0 arrived while waiting; 3 log entries read)"
        );
        assert!(
            blocks[1].starts_with("partition 0 offset 2\n  staged: none\n  failed at filter: "),
            "{out}"
        );
        assert!(
            blocks[2].starts_with("partition 0 offset 1\n  staged: {"),
            "{out}"
        );
        assert!(
            blocks[2].contains("\n  delivered: 1 output\n    output: {"),
            "{out}"
        );
        assert_eq!(
            blocks[3],
            "partition 0 offset 0\n  staged: none\n  filtered: filter\n"
        );

        // An empty log: no samples and the hint.
        let (outcome, out, _) = dev(RUN, DevLog::NotStarted, &pipeline).await;
        assert_eq!(outcome, DevOutcome::Done);
        assert!(out.contains(&format!("hint: {EMPTY_LOG_HINT}")), "{out}");
    }

    /// `--json` prints the API's `DryRunResponse`.
    #[tokio::test]
    async fn dev_run_json_matches_api_shape() {
        let config = config("");
        let pipeline = DevPipeline::build(&config, "p", None).unwrap();
        let args = [RUN, &["--json", "--last", "1"]].concat();
        let (outcome, out, _) = dev(&args, DevLog::Open(log(&[1, 2]).await), &pipeline).await;
        assert_eq!(outcome, DevOutcome::Done);
        let body: serde_json::Value = serde_json::from_str(&out).unwrap();
        let keys =
            |v: &serde_json::Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        assert_eq!(
            keys(&body),
            ["from_log", "hint", "samples", "scanned", "waited"]
        );
        assert_eq!(body["from_log"], 1);
        assert_eq!(body["hint"], serde_json::Value::Null);
        let sample = &body["samples"][0];
        assert_eq!(keys(sample), ["offset", "outcome", "partition", "staged"]);
        assert_eq!(
            (&sample["partition"], &sample["offset"]),
            (&0.into(), &1.into())
        );
        assert_eq!(sample["outcome"]["kind"], "delivered");
        let output = &sample["outcome"]["outputs"][0];
        assert_eq!(keys(output), ["change", "route"]);
        assert_eq!(sample["staged"][0], output["change"]);
        assert_eq!(output["change"]["after"]["id"]["v"], 2);

        let (_, out, _) = dev(&[RUN, &["--json"]].concat(), DevLog::NotStarted, &pipeline).await;
        let body: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(body["samples"], serde_json::json!([]));
        assert_eq!(body["hint"], EMPTY_LOG_HINT);
    }

    /// The export writes, oldest first, each change in payload v1 as step 5 receives it: after
    /// the built-ins (a hash applied), never the raw value.
    #[tokio::test]
    async fn dev_export_round_trips_payload_v1() {
        let config = config(
            "    columns:
      - tables: [public.t]
        hash: { columns: [note], key: \"0123456789abcdef0123456789abcdef\" }
        set: { tag: dev }
",
        );
        let pipeline = DevPipeline::build(&config, "p", None).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("changes.jsonl");
        let args = [
            "export",
            "--pipeline",
            "p",
            "--wait",
            "0s",
            "--out",
            file.to_str().unwrap(),
        ];
        let (outcome, out, warn) = dev(&args, DevLog::Open(log(&[1, 2, 3]).await), &pipeline).await;
        assert_eq!(outcome, DevOutcome::Done);
        assert_eq!((out.as_str(), warn.as_str()), ("", ""));
        let written = std::fs::read_to_string(&file).unwrap();
        assert!(!written.contains("secret"), "{written}");
        let lines: Vec<serde_json::Value> = written
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let ids: Vec<_> = lines
            .iter()
            .map(|l| l["after"]["id"]["v"].clone())
            .collect();
        assert_eq!(ids, [1, 2, 3], "oldest first");
        for line in &lines {
            assert_eq!(line["op"], "insert", "{line}");
            assert_eq!(line["after"]["tag"]["v"], "dev", "{line}");
            assert!(line["after"]["note"]["v"].is_string(), "{line}");
        }
        // The same lines on stdout with `--out -`, each as the chain stages it.
        let (_, out, _) = dev(&args[..5], DevLog::Open(log(&[1, 2, 3]).await), &pipeline).await;
        assert_eq!(out, written);
        let mut changes = vec![row(1), row(2), row(3)];
        SchemaCache::new(registry().await)
            .resolve(&mut changes)
            .await
            .unwrap();
        let staged = pipeline.chain.staged(changes).await;
        let want: Vec<serde_json::Value> = staged
            .changes
            .iter()
            .map(|c| serde_json::to_value(ChangeV1::new(c)).unwrap())
            .collect();
        assert_eq!(lines, want);
    }

    /// The dev loop's golden export: the SDK's pytest harness (`walle.testing.load_changes`)
    /// reads this file in `python/walle-sdk/tests/test_devloop_export.py`. It is written by the
    /// real export path over a fixture pipeline that masks `secret`, and covers an insert, an
    /// update that leaves a TOAST column out of `changed`, a delete and a read, plus a JSON null,
    /// an infinity timestamp and time 24:00. `WALLE_BLESS_DEVLOOP=1 cargo test -p walle
    /// devloop_export_golden` rewrites it.
    #[tokio::test]
    async fn devloop_export_golden_is_current() {
        const GOLDEN: &str = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/golden/devloop_export.jsonl"
        );
        let col = |name: &str, type_name: &str, key: Option<u16>| Column {
            name: name.into(),
            type_name: type_name.into(),
            nullable: key.is_none(),
            key_ordinal: key,
            source: serde_json::json!({}),
        };
        let registry: Arc<dyn SchemaRegistry> = Arc::new(MemorySchemaRegistry::new());
        registry
            .register(NewSchema {
                source_id: SourceId::from("s"),
                namespace: "public".into(),
                table: "t".into(),
                columns: vec![
                    col("id", "int8", Some(1)),
                    col("secret", "text", None),
                    col("body", "text", None),
                    col("doc", "jsonb", None),
                    col("seen_at", "timestamp", None),
                    col("closes_at", "time", None),
                ],
                first_position: Position::postgres(1, 0),
            })
            .await
            .unwrap();
        let image = |id: i64, secret: &str, body: Value, doc: serde_json::Value| {
            Row(vec![
                Value::Int(id),
                Value::Text(secret.into()),
                body,
                Value::Json(doc),
                Value::Timestamp(i64::MAX),
                Value::Time(86_400_000_000),
            ])
        };
        let change = |n: u64, op: Op, before: Option<Row>, after: Option<Row>| {
            let mut change = walle_testkit::change("s", n, n as i64);
            change.op = op;
            let id = before.iter().chain(&after).next().map(|r| r.0[0].clone());
            change.key = Row(vec![id.unwrap()]);
            change.before = before;
            change.after = after;
            change.txn = Some(Txn {
                id: n,
                commit_ts: 1_700_000_000_000_000 + n as i64,
                seq: 0,
                last: true,
            });
            change
        };
        let text = |s: &str| Value::Text(s.into());
        let mut update = change(
            2,
            Op::Update,
            None,
            // `body` is a TOAST column the update did not rewrite: its value here is a placeholder.
            Some(image(
                1,
                "tok-1234-new",
                Value::Null,
                serde_json::json!({"n": 2}),
            )),
        );
        update.changed_cols = Some(vec![0, 1, 3]);
        let changes = vec![
            change(
                1,
                Op::Insert,
                None,
                Some(image(
                    1,
                    "tok-1234-abcd",
                    text("hello"),
                    serde_json::Value::Null,
                )),
            ),
            update,
            change(
                3,
                Op::Delete,
                Some(image(
                    1,
                    "tok-1234-new",
                    text("hello"),
                    serde_json::json!({"n": 2}),
                )),
                None,
            ),
            change(
                4,
                Op::Read,
                None,
                Some(image(
                    2,
                    "tok-5678-wxyz",
                    text("bye"),
                    serde_json::json!([1, 2]),
                )),
            ),
        ];
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        let lease = WriterLease {
            writer: "test".into(),
            epoch: 1,
        };
        log.append(&lease, 0, changes).await.unwrap();
        let config = config(
            "    columns:
      - tables: [public.t]
        mask: { secret: { keep_last: 4 } }
",
        );
        let pipeline = DevPipeline::build(&config, "p", None).unwrap();
        let args = ["export", "--pipeline", "p", "--wait", "0s"];
        let (outcome, out, warn) = {
            let (mut out, mut warn) = (Vec::new(), Vec::new());
            let outcome = run_dev(
                action(&args),
                DevLog::Open(log),
                registry,
                &pipeline,
                &mut out,
                &mut warn,
            )
            .await
            .unwrap();
            (
                outcome,
                String::from_utf8(out).unwrap(),
                String::from_utf8(warn).unwrap(),
            )
        };
        assert_eq!((outcome, warn.as_str()), (DevOutcome::Done, ""));
        assert!(!out.contains("tok-"), "a raw value is exported");
        // The idempotency key is a blake3 hash: high-entropy test data that secret scanners flag
        // as an API key. Assert each line has one, then pin it to a low-entropy placeholder so
        // the golden holds no hash. The placeholder keeps the real key's length.
        const KEY: &str = "\"idempotency_key\":\"";
        let mut keyed = String::new();
        for line in out.lines() {
            let start = line
                .find(KEY)
                .expect("an exported line has an idempotency_key")
                + KEY.len();
            let len = line[start..].find('"').unwrap();
            assert!(len > 0, "an exported line has an empty idempotency_key");
            keyed.push_str(&line[..start]);
            keyed.push_str(&"0".repeat(len));
            keyed.push_str(&line[start + len..]);
            keyed.push('\n');
        }
        assert_eq!(keyed.lines().count(), 4, "{keyed}");
        let out = keyed;
        if std::env::var_os("WALLE_BLESS_DEVLOOP").is_some_and(|v| v == "1") {
            std::fs::create_dir_all(std::path::Path::new(GOLDEN).parent().unwrap()).unwrap();
            std::fs::write(GOLDEN, &out).unwrap();
        }
        let golden = std::fs::read_to_string(GOLDEN)
            .expect("the golden export (rerun with WALLE_BLESS_DEVLOOP=1)");
        assert!(
            golden == out,
            "{GOLDEN} is stale: rerun with WALLE_BLESS_DEVLOOP=1 cargo test -p walle devloop_export_golden"
        );
    }

    /// The edited config is what runs (D4): changing its filter changes the outcome.
    #[tokio::test]
    async fn dev_run_uses_edited_config() {
        let log = log(&[1]).await;
        let pass = DevPipeline::build(&config(""), "p", None).unwrap();
        let (_, out, _) = dev(RUN, DevLog::Open(Arc::clone(&log)), &pass).await;
        assert!(out.contains("delivered: 1 output"), "{out}");
        let edited =
            DevPipeline::build(&config("    filter: \"after.id != 1\"\n"), "p", None).unwrap();
        let (_, out, _) = dev(RUN, DevLog::Open(log), &edited).await;
        assert!(out.contains("filtered: filter"), "{out}");
        assert!(!out.contains("delivered"), "{out}");
        assert!(matches!(
            DevPipeline::build(&config(""), "nope", None),
            Err(DevCmdError::UnknownPipeline(id)) if id == "nope"
        ));
    }

    const ENRICHED: &str = "    enrich:
      - { name: customer, tables: [public.t], query: \"SELECT 1 AS id\", key: id, join_on: after.id }
";

    /// Ruling P9: an export that leaves changes out still writes the rest, warns on stderr, and
    /// ends partial (exit 3); with `--allow-partial` it warns and ends done. One with nothing
    /// left to write ends empty (exit 4, P16) either way. `run` shows them as `would retry`.
    #[tokio::test]
    async fn dev_export_partial_exits_3_unless_allowed() {
        let config = config(ENRICHED);
        let outage = || EnrichError {
            kind: EnrichErrorKind::Connect,
            message: "connection refused".into(),
        };
        let export = ["export", "--pipeline", "p", "--wait", "0s"];
        for (allow, want) in [(false, DevOutcome::Partial), (true, DevOutcome::Done)] {
            let enricher = Arc::new(MemoryEnricher::new());
            enricher.fail_next(outage());
            let pipeline = with_enricher(&config, enricher);
            let args = match allow {
                true => [&export[..], &["--allow-partial"]].concat(),
                false => export.to_vec(),
            };
            // Order 3 has no id to look up, so it needs no lookup and is staged.
            let mixed = log(&[1, 2]).await;
            let mut keyless = row(3);
            keyless.after = Some(Row(vec![Value::Null, Value::Text("n".into())]));
            let lease = WriterLease {
                writer: "test".into(),
                epoch: 1,
            };
            mixed.append(&lease, 0, vec![keyless]).await.unwrap();
            let (outcome, out, warn) = dev(&args, DevLog::Open(mixed), &pipeline).await;
            assert_eq!(outcome, want, "allow {allow}");
            assert_eq!(out.lines().count(), 1, "the keyless change: {out}");
            let first = warn.lines().next().unwrap();
            assert!(first.starts_with("2 changes skipped: "), "{warn}");
            assert!(first.contains("connection refused"), "{warn}");
            assert_eq!(warn.contains("--allow-partial"), !allow, "{warn}");

            let enricher = Arc::new(MemoryEnricher::new());
            enricher.fail_next(outage());
            let pipeline = with_enricher(&config, enricher);
            let (outcome, out, warn) =
                dev(&args, DevLog::Open(log(&[1, 2]).await), &pipeline).await;
            assert_eq!(
                (outcome, out.as_str()),
                (DevOutcome::Empty, ""),
                "allow {allow}"
            );
            assert!(warn.starts_with("2 changes skipped: "), "{warn}");
            assert!(warn.contains("nothing to export (exit 4)"), "{warn}");
        }
        let enricher = Arc::new(MemoryEnricher::new());
        enricher.fail_next(outage());
        let pipeline = with_enricher(&config, enricher);
        let (outcome, out, _) = dev(RUN, DevLog::Open(log(&[1]).await), &pipeline).await;
        assert_eq!(outcome, DevOutcome::Done, "findings are not failures");
        assert!(out.contains("would retry: "), "{out}");
    }

    /// The command on a SQLite system DB, read-only: a log that never started gives no samples
    /// (and creates nothing), then the samples a reader appended under the source's namespace.
    #[tokio::test]
    async fn dev_connects_read_only() {
        use walle_core::log::LogNamespaces as _;
        use walle_log_sqlite::{OpenOptions, SqliteDb, SqliteLog, SqliteSchemaRegistry, SqliteUrl};

        let dir = tempfile::tempdir().unwrap();
        let yaml = format!(
            "system_db: \"sqlite://{}\"
log: {{ partitions: 1 }}
sources:
  - {{ id: s, kind: postgres, connection: 'postgres://r@127.0.0.1:1/app', publication: p }}
pipelines:
  - {{ id: p, source: s, sink: {{ kind: stdout }} }}
",
            dir.path().join("walle.db").display()
        );
        let config = Config::parse_with_env(&yaml, |_| None).unwrap();
        let url = SqliteUrl::parse(&config.system_db).unwrap();
        let options = OpenOptions {
            create: true,
            readers: 1,
        };
        let db = SqliteDb::open(&url, options).await.unwrap();
        walle_log_sqlite::migrations::apply(&db).await.unwrap();
        let connect = |args: &'static [&'static str]| {
            let config = config.clone();
            async move {
                let (mut out, mut warn) = (Vec::new(), Vec::new());
                let outcome = connect_and_run_dev(&config, action(args), &mut out, &mut warn).await;
                (
                    outcome.unwrap(),
                    String::from_utf8(out).unwrap(),
                    String::from_utf8(warn).unwrap(),
                )
            }
        };
        let export = &["export", "--pipeline", "p", "--wait", "0s"];
        let (outcome, out, warn) = connect(export).await;
        assert_eq!((outcome, out.as_str()), (DevOutcome::Empty, ""));
        assert!(warn.starts_with(&format!("{EMPTY_LOG_HINT}\n")), "{warn}");
        let started: Option<i64> = sqlx::query_scalar("SELECT partitions FROM log_meta")
            .fetch_optional(db.reader())
            .await
            .unwrap();
        assert_eq!(started, None, "the log is not created");

        register(&SqliteSchemaRegistry::new(db.clone())).await;
        let log = SqliteLog::open(db.clone(), 1).await.unwrap();
        let namespaces = || async {
            let rows: Vec<String> = sqlx::query_scalar("SELECT namespace FROM log_namespaces")
                .fetch_all(db.reader())
                .await
                .unwrap();
            rows
        };
        // The log started, but the source has no namespace: its own hint, and none is created.
        let before = namespaces().await;
        assert!(!before.contains(&"s".to_owned()), "{before:?}");
        let (outcome, out, warn) = connect(export).await;
        assert_eq!((outcome, out.as_str()), (DevOutcome::Empty, ""));
        assert!(
            warn.starts_with(
                "source s has no log namespace yet (no walle process has run it on this system \
                 DB, or the source id changed)\n"
            ),
            "{warn}"
        );
        let (_, out, _) = connect(&["run", "--pipeline", "p", "--wait", "0s", "--json"]).await;
        let body: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert!(
            body["hint"]
                .as_str()
                .unwrap()
                .starts_with("source s has no log namespace yet"),
            "{body}"
        );
        assert_eq!(namespaces().await, before, "no namespace is created");

        let view = log.open(&SourceId::from("s")).await.unwrap();
        let lease = WriterLease {
            writer: "reader:s".into(),
            epoch: 1,
        };
        view.append(&lease, 0, vec![row(1), row(2)]).await.unwrap();
        let (outcome, out, _) =
            connect(&["run", "--pipeline", "p", "--wait", "0s", "--json"]).await;
        assert_eq!(outcome, DevOutcome::Done);
        let body: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(body["from_log"], 2, "{body}");
        let ids: Vec<_> = body["samples"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["staged"][0]["after"]["id"]["v"].clone())
            .collect();
        assert_eq!(ids, [2, 1], "newest first");
        let error = connect_and_run_dev(
            &config,
            action(&["run", "--pipeline", "nope"]),
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, DevCmdError::UnknownPipeline(_)), "{error}");
    }

    /// Under the `python` feature the command loads the pipeline's functions itself, as
    /// `walle run` does, and the dry run calls them; the export stops before them.
    #[cfg(feature = "python")]
    #[tokio::test]
    async fn dev_run_calls_python_functions() {
        let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
        let venv = crate::python::venv().unwrap_or_else(|_| repo.join("python/walle-sdk/.venv"));
        let mut config = Config::load(&repo.join("examples/walle-python.yaml")).unwrap();
        config.pipelines[0].functions[0].path = repo.join("examples/functions/orders.py");
        config.sources[0].connection = "postgres://u@127.0.0.1:1/app".into();
        let registry: Arc<dyn SchemaRegistry> = Arc::new(MemorySchemaRegistry::new());
        let col = |name: &str, type_name: &str, key: Option<u16>| Column {
            name: name.into(),
            type_name: type_name.into(),
            nullable: key.is_none(),
            key_ordinal: key,
            source: serde_json::json!({}),
        };
        registry
            .register(NewSchema {
                source_id: SourceId::from("main"),
                namespace: "public".into(),
                table: "orders".into(),
                columns: vec![
                    col("id", "int8", Some(1)),
                    col("total", "numeric", None),
                    col("note", "text", None),
                ],
                first_position: Position::postgres(1, 0),
            })
            .await
            .unwrap();
        let id = "orders-to-stdout";
        let step =
            crate::python::load_one_with(&config, registry.as_ref(), &noop_meter(), venv, id)
                .await
                .unwrap();
        assert!(step.is_some(), "the pipeline has functions");
        let pipeline = DevPipeline::build(&config, id, step).unwrap();
        let mut change = walle_testkit::change("main", 2, 7);
        change.table = "orders".into();
        change.after = Some(Row(vec![
            Value::Int(7),
            Value::Null,
            Value::Text("n".into()),
        ]));
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        let lease = WriterLease {
            writer: "test".into(),
            epoch: 1,
        };
        log.append(&lease, 0, vec![change]).await.unwrap();
        let run = |args: &'static [&'static str]| {
            let (log, registry, pipeline) = (Arc::clone(&log), Arc::clone(&registry), &pipeline);
            async move {
                let (mut out, mut warn) = (Vec::new(), Vec::new());
                run_dev(
                    action(args),
                    DevLog::Open(log),
                    registry,
                    pipeline,
                    &mut out,
                    &mut warn,
                )
                .await
                .unwrap();
                String::from_utf8(out).unwrap()
            }
        };
        let out = run(&[
            "run",
            "--pipeline",
            "orders-to-stdout",
            "--wait",
            "0s",
            "--json",
        ])
        .await;
        let body: serde_json::Value = serde_json::from_str(&out).unwrap();
        let outcome = &body["samples"][0]["outcome"];
        assert_eq!(outcome["kind"], "delivered", "{body}");
        assert_eq!(
            outcome["outputs"][0]["change"]["after"]["source_op"]["v"], "insert",
            "{body}"
        );
        let out = run(&["export", "--pipeline", "orders-to-stdout", "--wait", "0s"]).await;
        let line: serde_json::Value = serde_json::from_str(out.trim_end()).unwrap();
        assert!(
            line["after"].get("source_op").is_none(),
            "before step 5: {line}"
        );
    }
}
