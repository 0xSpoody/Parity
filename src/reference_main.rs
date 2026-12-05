use std::{path::PathBuf, str::FromStr};

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use parity_db::{
    catalog::is_isolated_test,
    reference::{audit, fixture, publication},
};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};

#[derive(Parser)]
#[command(about = "Offline index reference-data verification")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Verify an NSE file offline. No database connection or artifact retention.
    Audit {
        #[arg(long, value_enum)]
        profile: audit::Profile,
        #[arg(long)]
        file: PathBuf,
    },
    /// Validate a normalized synthetic JSONL file offline.
    CheckFixture {
        #[arg(long)]
        file: PathBuf,
    },
    /// Publish a synthetic JSONL file to a disposable loopback test database.
    PublishFixture {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        archive: PathBuf,
    },
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Audit { profile, file } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&audit::run(profile, &file)?)?
            );
        }
        Command::CheckFixture { file } => {
            let input = fixture::read(&file)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "revision": input.manifest.revision,
                    "sha256": hex::encode(input.artifact.sha256),
                    "unique_records": input.unique(),
                    "duplicate_records": input.duplicates,
                    "parse_ms": input.elapsed_ms,
                }))?
            );
        }
        Command::PublishFixture { file, archive } => {
            let url = std::env::var("PARITY_REFERENCE_DATABASE_URL")
                .context("PARITY_REFERENCE_DATABASE_URL is required")?;
            let options =
                PgConnectOptions::from_str(&url).context("invalid reference database URL")?;
            ensure!(
                is_isolated_test(&options),
                "publisher requires a disposable loopback parity_test database"
            );
            let mut db = PgConnection::connect_with(&options).await?;
            let receipt = publication::publish_fixture(&mut db, &file, &archive).await?;
            println!("{}", serde_json::to_string_pretty(&receipt)?);
            ensure!(receipt.error.is_none(), "reference fixture rejected");
        }
    }
    Ok(())
}
