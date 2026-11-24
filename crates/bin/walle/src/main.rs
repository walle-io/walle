use clap::Parser;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::writer::BoxMakeWriter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{EnvFilter, Layer as _};
use walle::{
    backfill,
    cli::{Cli, Command},
    config::Config,
    dlq, run, schemas,
};
use walle_telemetry::Telemetry;

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match try_main().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn try_main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    // Fail on a bad filter before anything starts.
    EnvFilter::try_new(&cli.log)?;
    let config = Config::load(&cli.config)?;

    // Operator commands print their result on stdout; logs stay out of it, and they have no
    // use for telemetry.
    if cli.command.is_some() {
        init_logging(&cli.log, true, None)?;
    }
    if let Some(Command::Dlq(args)) = cli.command {
        let cmd = args.into_command()?;
        let mut out = std::io::stdout().lock();
        if let Err(e) = dlq::connect_and_run_dlq(&config, cmd, &mut out).await {
            tracing::error!(error = %e, "dlq command failed");
            return Err(e.into());
        }
        return Ok(());
    }
    if let Some(Command::Backfill(args)) = cli.command {
        let mut out = std::io::stdout().lock();
        if let Err(e) = backfill::connect_and_run_backfill(&config, args.action, &mut out).await {
            tracing::error!(error = %e, "backfill command failed");
            return Err(e.into());
        }
        return Ok(());
    }
    if let Some(Command::Schemas(args)) = cli.command {
        let mut out = std::io::stdout().lock();
        if let Err(e) = schemas::connect_and_run_schemas(&config, args.action, &mut out).await {
            tracing::error!(error = %e, "schemas command failed");
            return Err(e.into());
        }
        return Ok(());
    }

    // Telemetry comes up before anything else, and goes down after `run` returns either way.
    let telemetry = Telemetry::start(config.telemetry.as_ref()).await?;
    init_logging(&cli.log, false, Some(&telemetry))?;
    let roles = cli.effective_roles();
    tracing::info!(?roles, config = %cli.config.display(), "starting walle");

    let shutdown = CancellationToken::new();
    tokio::spawn(cancel_on_signal(shutdown.clone()));
    let result = run::run(config, roles, shutdown, &telemetry).await;
    telemetry.shutdown().await;
    if let Err(e) = result {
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
fn init_logging(
    filter: &str,
    to_stderr: bool,
    telemetry: Option<&Telemetry>,
) -> Result<(), Box<dyn std::error::Error>> {
    let filter = EnvFilter::try_new(filter)?;
    let writer = if to_stderr {
        BoxMakeWriter::new(std::io::stderr)
    } else {
        BoxMakeWriter::new(std::io::stdout)
    };
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(writer)
                .with_filter(filter),
        )
        .with(
            telemetry
                .and_then(Telemetry::tracing_layer)
                .map(|layer| layer.with_filter(trace_targets())),
        )
        .try_init()?;
    Ok(())
}

/// Cancel `shutdown` on SIGINT or SIGTERM.
async fn cancel_on_signal(shutdown: CancellationToken) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let (Ok(mut term), Ok(mut int)) = (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        ) else {
            tracing::error!("cannot install signal handlers");
            return;
        };
        tokio::select! {
            _ = term.recv() => tracing::info!("SIGTERM received, shutting down"),
            _ = int.recv() => tracing::info!("SIGINT received, shutting down"),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("interrupt received, shutting down");
    }
    shutdown.cancel();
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
