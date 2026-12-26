use clap::Parser;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::writer::BoxMakeWriter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{EnvFilter, Layer as _};
use walle::{
    admin, backfill, check,
    cli::{self, Cli, Command, LogFormat, Role},
    cluster_cmd,
    config::{Config, LogMasker},
    describe, dev_cmd, dlq, health, log_cmd,
    masking::MaskingMakeWriter,
    migrate, replay_cmd, run, schemas, shutdown as stop, token, types_cmd,
};
use walle_core::health::Readiness;
use walle_telemetry::Telemetry;

/// Longest the admin listener's stop waits for in-flight requests, on every exit path.
const ADMIN_STOP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(e) => {
            let args: Vec<std::ffi::OsString> = std::env::args_os().collect();
            let Some(text) = cli::redacted_usage_error(&args, &e) else {
                e.exit();
            };
            eprintln!("{text}");
            return std::process::ExitCode::from(2);
        }
    };
    // A process pool's child (plan 16e): before any config, logging or telemetry, since it has
    // none; its stdout and stderr are logged by its parent.
    #[cfg(feature = "python")]
    if let Some(Command::PythonWorker) = cli.command {
        return tokio::task::block_in_place(walle_python::pool::serve);
    }
    match try_main(cli).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn try_main(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    // Fail on a bad filter before anything starts.
    EnvFilter::try_new(&cli.log)?;
    // A probe with an explicit URL needs no config; without one it loads and validates the whole
    // config (every `${ENV}` it references must be set) to find `admin`.
    if let Some(Command::Health(args)) = &cli.command {
        let admin = match &args.url {
            Some(_) => Default::default(),
            None => Config::load(&cli.config)?.admin,
        };
        let healthy = health::run_health(&admin, args, &mut std::io::stdout().lock()).await?;
        return match healthy {
            true => Ok(()),
            false => std::process::exit(1),
        };
    }
    // A token is made without a config: it goes into one.
    if let Some(Command::Token(args)) = &cli.command {
        token::run_token(&args.action, &mut std::io::stdout().lock())?;
        return Ok(());
    }
    if let Some(Command::SessionKey) = &cli.command {
        token::run_session_key(&mut std::io::stdout().lock(), &mut std::io::stderr())?;
        return Ok(());
    }
    // `check` reports a config that does not load as a finding, so it runs before the load.
    if let Some(Command::Check { connect, json }) = cli.command {
        let ok = check::run_check(&cli.config, connect, json, &mut std::io::stdout().lock()).await;
        return match ok {
            true => Ok(()),
            false => std::process::exit(1),
        };
    }
    let config = Config::load(&cli.config)?;

    // Operator commands print their result on stdout; logs stay out of it, and they have no
    // use for telemetry.
    if cli.command.is_some() {
        init_logging(&cli.log, cli.log_format, true, None, config.log_masker())?;
    }
    // A SQLite system DB has no cluster: say so rather than check its migrations.
    if matches!(cli.command, Some(Command::Cluster(_)))
        && let Err(e) = cluster_cmd::refuse_sqlite(&config)
    {
        tracing::error!(error = %e, "cluster command failed");
        return Err(e.into());
    }
    // Their stores would migrate on connect: only `walle migrate` and a start with `auto` write
    // the system DB's schemas, so these refuse a system DB that is not current.
    if matches!(
        cli.command,
        Some(
            Command::Dlq(_)
                | Command::Log(_)
                | Command::Backfill(_)
                | Command::Replay(_)
                | Command::Dev(_)
                | Command::Schemas(_)
                | Command::Types(_)
                | Command::Cluster(_)
        )
    ) && let Err(e) = migrate::require_current(&config).await
    {
        let e = config.interpolated.mask(e.to_string());
        tracing::error!(error = %e, "system DB check failed");
        return Err(e.into());
    }
    if let Some(Command::Dlq(args)) = cli.command {
        let cmd = args.into_command()?;
        let mut out = std::io::stdout().lock();
        if let Err(e) = dlq::connect_and_run_dlq(&config, cmd, &mut out).await {
            let e = config.interpolated.mask(e.to_string());
            tracing::error!(error = %e, "dlq command failed");
            return Err(e.into());
        }
        return Ok(());
    }
    if let Some(Command::Log(args)) = cli.command {
        let mut out = std::io::stdout().lock();
        if let Err(e) = log_cmd::connect_and_run_log(&config, args.action, &mut out).await {
            let e = config.interpolated.mask(e.to_string());
            tracing::error!(error = %e, "log command failed");
            return Err(e.into());
        }
        return Ok(());
    }
    if let Some(Command::Dev(args)) = cli.command {
        let mut out = std::io::stdout().lock();
        // Unlocked: the logs go to stderr, from other threads too (the Python load, the type
        // check thread, SQLite's connection threads), and would block on a lock held here.
        let mut warn = std::io::stderr();
        return match dev_cmd::connect_and_run_dev(&config, args.action, &mut out, &mut warn).await {
            Ok(dev_cmd::DevOutcome::Done) => Ok(()),
            Ok(outcome @ (dev_cmd::DevOutcome::Partial | dev_cmd::DevOutcome::Empty)) => {
                use std::io::Write as _;
                out.flush()?;
                std::process::exit(outcome.exit_code());
            }
            Err(e) => {
                let e = config.interpolated.mask(e.to_string());
                tracing::error!(error = %e, "dev command failed");
                Err(e.into())
            }
        };
    }
    if let Some(Command::Cluster(args)) = cli.command {
        let mut out = std::io::stdout().lock();
        if let Err(e) = cluster_cmd::connect_and_run_cluster(&config, args.action, &mut out).await {
            let e = config.interpolated.mask(e.to_string());
            tracing::error!(error = %e, "cluster command failed");
            return Err(e.into());
        }
        return Ok(());
    }
    if let Some(Command::Describe { connect, json }) = cli.command {
        let mut out = std::io::stdout().lock();
        if let Err(e) = describe::run_describe(&config, connect, json, &mut out).await {
            let e = config.interpolated.mask(e.to_string());
            tracing::error!(error = %e, "describe command failed");
            return Err(e.into());
        }
        return Ok(());
    }
    if let Some(Command::Migrate {
        dry_run,
        json,
        require_stopped,
    }) = cli.command
    {
        let mut out = std::io::stdout().lock();
        return match migrate::run_migrate(&config, dry_run, json, require_stopped, &mut out).await {
            Ok(true) => Ok(()),
            Ok(false) => std::process::exit(1),
            Err(e) => {
                let e = config.interpolated.mask(e.to_string());
                tracing::error!(error = %e, "migrate command failed");
                Err(e.into())
            }
        };
    }
    if let Some(Command::Backfill(args)) = cli.command {
        let mut out = std::io::stdout().lock();
        if let Err(e) = backfill::connect_and_run_backfill(&config, args.action, &mut out).await {
            let e = config.interpolated.mask(e.to_string());
            tracing::error!(error = %e, "backfill command failed");
            return Err(e.into());
        }
        return Ok(());
    }
    if let Some(Command::Replay(args)) = cli.command {
        // Unlocked, both: logs reach stderr from other threads too.
        let (mut out, mut err) = (std::io::stdout(), std::io::stderr());
        let run = replay_cmd::connect_and_run_replay(
            &config,
            &cli.config,
            args.action,
            &mut out,
            &mut err,
        );
        if let Err(e) = run.await {
            use std::io::Write as _;
            let code = e.exit_code();
            let e = config.interpolated.mask(e.to_string());
            tracing::error!(error = %e, "replay command failed");
            // Not `eprintln!`: with standard error closed it would panic, and lose the code.
            let _ = writeln!(std::io::stderr(), "error: {e}");
            std::process::exit(code.into());
        }
        return Ok(());
    }
    if let Some(Command::Schemas(args)) = cli.command {
        let mut out = std::io::stdout().lock();
        if let Err(e) = schemas::connect_and_run_schemas(&config, args.action, &mut out).await {
            let e = config.interpolated.mask(e.to_string());
            tracing::error!(error = %e, "schemas command failed");
            return Err(e.into());
        }
        return Ok(());
    }
    if let Some(Command::Types(args)) = cli.command {
        let mut out = std::io::stdout().lock();
        if let Err(e) = types_cmd::connect_and_run_types(&config, args.action, &mut out).await {
            let e = config.interpolated.mask(e.to_string());
            tracing::error!(error = %e, "types command failed");
            return Err(e.into());
        }
        return Ok(());
    }

    // The admin and api ports are bound first so a busy port fails before anything connects.
    // Telemetry comes up next and goes down after `run` returns either way.
    // Their errors can quote config values (an OTLP endpoint, a TLS path): masked.
    let mask = |e: &dyn std::fmt::Display| -> Box<dyn std::error::Error> {
        config.interpolated.mask(e.to_string()).into()
    };
    let roles = cli.effective_roles();
    let admin_bound = match config.admin.enabled {
        true => Some(
            admin::bind(config.admin.listen)
                .await
                .map_err(|e| mask(&e))?,
        ),
        false => None,
    };
    let api_bound = match &config.api {
        Some(api) if roles.contains(&Role::Api) => Some(
            walle_api::server::bind_config(api)
                .await
                .map_err(|e| mask(&e))?,
        ),
        _ => None,
    };
    // Distributed mode: `service.instance.id` is the instance id the process registers under.
    let instance = (config.cluster_mode() == walle_core::cluster::ClusterMode::Distributed)
        .then(uuid::Uuid::now_v7);
    let telemetry = Telemetry::start_instance(config.telemetry.as_ref(), instance)
        .await
        .map_err(|e| mask(&e))?;
    init_logging(
        &cli.log,
        cli.log_format,
        false,
        Some(&telemetry),
        config.log_masker(),
    )?;
    tracing::info!(?roles, config = %cli.config.display(), "starting walle");
    if let Some(warning) = config.ignored_sqlite_settings() {
        tracing::warn!("{warning}");
    }

    let shutdown = CancellationToken::new();
    let readiness = Readiness::new();
    tokio::spawn(stop::signals(shutdown.clone(), readiness.clone()));
    let server = admin_bound.map(|bound| {
        tracing::info!(addr = %bound.addr(), "admin listener up");
        admin::serve(
            bound,
            admin::AdminState {
                readiness: readiness.clone(),
                metrics: telemetry.metrics_encoder(),
            },
        )
    });
    let timeout = config.shutdown_timeout;
    let outcome = stop::run_until_deadline(
        run::run(
            config,
            roles,
            api_bound,
            shutdown.clone(),
            &telemetry,
            &readiness,
        ),
        &shutdown,
        timeout,
    )
    .await;
    if outcome.is_err() {
        tracing::error!(
            shutdown_timeout = %humantime::format_duration(timeout),
            "shutdown deadline exceeded, exiting"
        );
    }
    if let Some(server) = server
        && tokio::time::timeout(ADMIN_STOP_TIMEOUT, server.stop())
            .await
            .is_err()
    {
        tracing::warn!(
            timeout = %humantime::format_duration(ADMIN_STOP_TIMEOUT),
            "admin listener did not stop in time"
        );
    }
    telemetry.shutdown().await;
    let Ok(result) = outcome else {
        // Returning would drop the runtime, which waits for blocking tasks.
        std::process::exit(1);
    };
    if let Err(e) = result {
        // `run` masks its errors.
        tracing::error!(error = %e, "walle stopped on error");
        return Err(e.into());
    }
    tracing::info!("stopped");
    Ok(())
}

/// Spans exported as traces: walle's own crates at INFO and above (a target matches by prefix, so
/// `walle` covers every `walle_*` crate). Dependencies (sqlx, etl, tonic, hyper, the OTLP exporter
/// itself) never become sampled root spans.
fn trace_targets() -> Targets {
    Targets::new().with_target("walle", tracing::Level::INFO)
}

/// Installs the global subscriber: a fmt layer filtered by the `filter` directives plus, when traces are
/// enabled, the span exporter (unfiltered, so the log level does not thin out traces).
///
/// With a `masker` (the loaded config's secrets), every formatted event is masked before it is
/// written, whichever task logged it; without one (nothing to mask, or a command that logs
/// before it reads a config) the plain writer is used.
fn init_logging(
    filter: &str,
    format: LogFormat,
    to_stderr: bool,
    telemetry: Option<&Telemetry>,
    masker: Option<LogMasker>,
) -> Result<(), Box<dyn std::error::Error>> {
    let filter = EnvFilter::try_new(filter)?;
    let writer = if to_stderr {
        BoxMakeWriter::new(std::io::stderr)
    } else {
        BoxMakeWriter::new(std::io::stdout)
    };
    let writer = match masker {
        Some(masker) => MaskingMakeWriter::new(writer, masker).boxed(),
        None => writer,
    };
    let fmt = tracing_subscriber::fmt::layer().with_writer(writer);
    let fmt = match format {
        LogFormat::Text => fmt.with_filter(filter).boxed(),
        LogFormat::Json => fmt.json().with_filter(filter).boxed(),
    };
    tracing_subscriber::registry()
        .with(fmt)
        .with(
            telemetry
                .and_then(Telemetry::tracing_layer)
                .map(|layer| layer.with_filter(trace_targets())),
        )
        .try_init()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::Level;

    #[test]
    fn trace_targets_enable_only_walle_crates() {
        let targets = trace_targets();
        for ours in [
            "walle_worker",
            "walle_source_postgres",
            "walle_telemetry::metered_log",
            "walle::run",
        ] {
            assert!(targets.would_enable(ours, &Level::INFO), "{ours}");
        }
        assert!(!targets.would_enable("walle_worker", &Level::DEBUG));
        for theirs in [
            "sqlx::query",
            "hyper::proto",
            "tonic::transport",
            "etl::pipeline",
        ] {
            assert!(!targets.would_enable(theirs, &Level::ERROR), "{theirs}");
        }
    }
}
