use std::{path::PathBuf, time::Duration};

use clap::{Parser, Subcommand};
use parity_db::market_data::kite::{PilotConfig, run_pilot};

#[derive(Parser)]
#[command(about = "Parity Kite Connect V3 market-data tools")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the read-only pilot as a provider-authorized eligible operator.
    LivePilot {
        #[arg(long)]
        approval_manifest: PathBuf,
        #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..=300))]
        seconds: u64,
    },
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::LivePilot {
            approval_manifest,
            seconds,
        } => {
            run_pilot(
                PilotConfig::read(&approval_manifest)?,
                Duration::from_secs(seconds),
            )
            .await?;
        }
    }
    Ok(())
}
