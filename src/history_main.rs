use std::{path::PathBuf, time::Instant};

use anyhow::{Context, Result};
use chrono::{DateTime, TimeDelta, Utc};
use clap::{Parser, Subcommand};
use parity_db::history::{History, Journal, synthetic::Fixture};
use uuid::Uuid;

#[derive(Parser)]
#[command(about = "Isolated synthetic historical storage slice")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the same synthetic market and candle paths with an optional local capture.
    Produce {
        #[arg(long)]
        journal: Option<PathBuf>,
        #[arg(long)]
        stream: Uuid,
        #[arg(long)]
        epoch: Uuid,
        #[arg(long)]
        predecessor: Option<Uuid>,
        #[arg(long)]
        from: DateTime<Utc>,
        #[arg(long, default_value_t = 10_000, value_parser = clap::value_parser!(u64).range(1..=100_000))]
        events: u64,
        #[arg(long, default_value_t = 1_000, value_parser = clap::value_parser!(u32).range(1..=30_000))]
        rate: u32,
        #[arg(long, default_value_t = 8_192)]
        queue: usize,
        #[arg(long, default_value_t = 32 * 1024 * 1024)]
        bytes: u64,
        /// Dispatch at the original millisecond schedule.
        #[arg(long)]
        paced: bool,
    },
    Migrate,
    Replay {
        journal: PathBuf,
    },
    Read {
        journal: PathBuf,
    },
}

async fn local_history() -> Result<History> {
    let options = std::env::var("PARITY_HISTORY_SLICE_URL")
        .context("set PARITY_HISTORY_SLICE_URL for the isolated history database")?
        .parse()?;
    History::connect(options).await
}

#[tokio::main]
async fn main() -> Result<()> {
    match Args::parse().command {
        Command::Produce {
            journal,
            stream,
            epoch,
            predecessor,
            from,
            events,
            rate,
            queue,
            bytes,
            paced,
        } => {
            let until = from
                .checked_add_signed(TimeDelta::seconds(events.div_ceil(rate.into()) as i64))
                .context("fixture coverage outside supported time")?;
            let mut fixture = Fixture::new(stream, epoch, predecessor, from, until)?;
            let capture = journal
                .as_deref()
                .map(|path| fixture.capture(path, queue, bytes))
                .transpose()?;
            let start = Instant::now();
            let result = if paced {
                fixture.run_paced(events, rate, capture.as_ref())
            } else {
                fixture.run(events, rate, capture.as_ref())
            };
            let synced_frames = capture
                .map(|capture| capture.finish(result.is_ok()))
                .transpose()?;
            println!(
                "{}",
                serde_json::json!({
                    "live": result?, "synced_frames_including_close": synced_frames,
                    "elapsed_through_journal_sync_seconds": start.elapsed().as_secs_f64()
                })
            );
        }
        Command::Migrate => local_history().await?.migrate().await?,
        Command::Replay { journal } => {
            let mut store = local_history().await?;
            let start = Instant::now();
            let progress = store.replay(&journal).await?;
            println!(
                "{}",
                serde_json::json!({
                    "progress": progress, "elapsed_through_commit_seconds": start.elapsed().as_secs_f64()
                })
            );
        }
        Command::Read { journal } => {
            let epoch = Journal::open(&journal)?.epoch().clone();
            let mut store = local_history().await?;
            let trades = store
                .observations(epoch.stream, epoch.from, epoch.until, 10_000)
                .await?;
            let editions = store
                .editions(epoch.stream, epoch.from, epoch.until, 10_000)
                .await?;
            println!(
                "{}",
                serde_json::json!({"trades": trades, "editions": editions})
            );
        }
    }
    Ok(())
}
