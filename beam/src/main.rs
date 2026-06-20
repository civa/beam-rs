use anyhow::Result;
use beam_lib::{Config, Relay};
use clap::Parser;

#[derive(Parser)]
#[command(name = "beam", about = "Custom Solana TPU sender", version)]
struct Cli {
    #[arg(long, short, env = "BEAM_CONFIG", default_value = "beam.yaml")]
    config: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cli = Cli::parse();
    let cfg = Config::load(&cli.config)?;
    Relay::new(cfg).await?.run().await
}
