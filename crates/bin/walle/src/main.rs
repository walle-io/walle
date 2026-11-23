use clap::Parser;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;
use walle::{
    cli::{Cli, Command},
    config::Config,
    dlq, run,
};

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
    let filter = EnvFilter::try_new(&cli.log)?;
    // Operator commands print their result on stdout; logs stay out of it.
    if cli.command.is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }

    let config = Config::load(&cli.config)?;
    if let Some(Command::Dlq(args)) = cli.command {
        let cmd = args.into_command()?;
        let mut out = std::io::stdout().lock();
        if let Err(e) = dlq::connect_and_run_dlq(&config, cmd, &mut out).await {
            tracing::error!(error = %e, "dlq command failed");
            return Err(e.into());
        }
        return Ok(());
    }
    let roles = cli.effective_roles();
    tracing::info!(?roles, config = %cli.config.display(), "starting walle");

    let shutdown = CancellationToken::new();
    tokio::spawn(cancel_on_signal(shutdown.clone()));
    if let Err(e) = run::run(config, roles, shutdown).await {
        tracing::error!(error = %e, "walle stopped on error");
        return Err(e.into());
    }
    tracing::info!("stopped");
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
