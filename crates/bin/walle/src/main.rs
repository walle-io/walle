mod cli;
mod registry;

use clap::Parser;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = cli::Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_new(&cli.log)?)
        .init();

    let roles = cli.effective_roles();
    let sinks = registry::default_sink_registry().kinds();
    tracing::info!(?roles, ?sinks, config = %cli.config.display(), "starting walle");

    tokio::signal::ctrl_c().await?;
    tracing::info!("shutting down");
    Ok(())
}
