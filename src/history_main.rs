use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::Instant,
};

use anyhow::{Context, Result};
use chrono::{DateTime, TimeDelta, Utc};
use clap::{Parser, Subcommand};
use parity_db::history::{
    DrainOptions, History, Journal, SegmentOptions, Spool, stream_capture, synthetic::Fixture,
};
use sqlx::postgres::PgConnectOptions;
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
        /// Write a bounded, segmented journal that can be drained while this producer runs.
        #[arg(long, conflicts_with = "journal")]
        spool: Option<PathBuf>,
        #[arg(long, requires = "spool")]
        with_drain: bool,
        #[arg(long)]
        profile: bool,
        #[command(flatten)]
        worker: WorkerArgs,
        #[arg(long, default_value_t = 32)]
        segments: usize,
        #[arg(long, default_value_t = 256 * 1024)]
        segment_bytes: usize,
        #[arg(long, default_value_t = 512)]
        group_frames: usize,
        #[arg(long, default_value_t = 125)]
        group_age_ms: u64,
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
        #[arg(long, default_value_t = 1_000, value_parser = clap::value_parser!(u32).range(1..=100_000))]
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
    Drain {
        spool: PathBuf,
        #[arg(long)]
        profile: bool,
        #[command(flatten)]
        worker: WorkerArgs,
    },
    Replay {
        journal: PathBuf,
        #[arg(long)]
        profile: bool,
    },
    Read {
        journal: PathBuf,
    },
}

#[derive(clap::Args)]
struct WorkerArgs {
    #[arg(long, default_value_t = 15_000)]
    retry_ms: u64,
    #[arg(long, default_value_t = 512)]
    batch_frames: usize,
    #[arg(long, default_value_t = 192 * 1024)]
    batch_bytes: usize,
    #[arg(long)]
    fresh_stage: bool,
}

impl From<WorkerArgs> for DrainOptions {
    fn from(args: WorkerArgs) -> Self {
        Self {
            retry_ms: args.retry_ms,
            batch_frames: args.batch_frames,
            batch_bytes: args.batch_bytes,
            reuse_stage: !args.fresh_stage,
        }
    }
}

fn history_options() -> Result<PgConnectOptions> {
    Ok(std::env::var("PARITY_HISTORY_SLICE_URL")
        .context("set PARITY_HISTORY_SLICE_URL for the isolated history database")?
        .parse()?)
}

async fn local_history() -> Result<History> {
    History::connect(history_options()?).await
}

struct Profile {
    sender: Option<mpsc::SyncSender<serde_json::Value>>,
    dropped: Arc<AtomicU64>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Profile {
    fn new() -> Result<Self> {
        let (sender, receiver) = mpsc::sync_channel(256);
        let dropped = Arc::new(AtomicU64::new(0));
        let dropped_on_worker = Arc::clone(&dropped);
        let worker = thread::Builder::new()
            .name("history-profile".into())
            .spawn(move || {
                for value in receiver {
                    eprintln!("{value}");
                }
                eprintln!(
                    "{}",
                    serde_json::json!({"profile_dropped":dropped_on_worker.load(Ordering::Relaxed)})
                );
            })?;
        Ok(Self {
            sender: Some(sender),
            dropped,
            worker: Some(worker),
        })
    }

    fn events(&self, profile: bool) -> impl FnMut(serde_json::Value) + Send + 'static {
        let sender = self.sender.as_ref().expect("profile is running").clone();
        let dropped = Arc::clone(&self.dropped);
        move |value| {
            if (profile || value.get("state").is_some()) && sender.try_send(value).is_err() {
                dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl Drop for Profile {
    fn drop(&mut self) {
        drop(self.sender.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    match Args::parse().command {
        Command::Produce {
            journal,
            spool,
            with_drain,
            worker,
            profile,
            segments,
            segment_bytes,
            group_frames,
            group_age_ms,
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
            let diagnostics = Profile::new()?;
            let until = from
                .checked_add_signed(TimeDelta::seconds(events.div_ceil(rate.into()) as i64))
                .context("fixture coverage outside supported time")?;
            let mut fixture = Fixture::new(stream, epoch, predecessor, from, until)?;
            let options = with_drain.then(history_options).transpose()?;
            let segmented = spool
                .as_deref()
                .map(|path| {
                    stream_capture(
                        path,
                        fixture.epoch.clone(),
                        queue,
                        SegmentOptions {
                            segment_bytes,
                            max_segments: segments,
                            group_frames,
                            age_ms: group_age_ms,
                        },
                        diagnostics.events(profile),
                    )
                })
                .transpose()?;
            let (spool, capture) = segmented.unzip();
            let drain = spool
                .zip(options)
                .map(|(spool, options)| {
                    spool.spawn_drain(options, worker.into(), diagnostics.events(profile))
                })
                .transpose()?;
            let capture = capture.or(journal
                .as_deref()
                .map(|path| fixture.capture(path, queue, bytes))
                .transpose()?);
            let start = Instant::now();
            let result = if paced {
                fixture.run_paced(events, rate, capture.as_ref())
            } else {
                fixture.run(events, rate, capture.as_ref())
            };
            let queued_trades = capture.as_ref().map(|capture| capture.queued_trades());
            let capture_queue = capture.as_ref().map(|capture| capture.queue_metrics());
            let synced_frames = capture
                .map(|capture| capture.finish(result.is_ok()))
                .transpose();
            let elapsed_through_journal_sync_seconds = start.elapsed().as_secs_f64();
            let drained = match drain {
                Some(task) => Some(
                    task.join()
                        .map_err(|_| anyhow::anyhow!("history drainer panicked"))??,
                ),
                None => None,
            };
            println!(
                "{}",
                serde_json::json!({
                    "live": result?, "queued_trades": queued_trades,
                    "capture_queue":capture_queue,
                    "synced_frames_including_close": synced_frames?,
                    "elapsed_through_journal_sync_seconds": elapsed_through_journal_sync_seconds,
                    "drain": drained
                })
            );
        }
        Command::Migrate => local_history().await?.migrate().await?,
        Command::Drain {
            spool,
            profile,
            worker,
        } => {
            let spool = Spool::open(&spool)?;
            let diagnostics = Profile::new()?;
            let result = spool
                .drain(
                    history_options()?,
                    worker.into(),
                    diagnostics.events(profile),
                )
                .await?;
            println!("{}", serde_json::to_string(&result)?);
        }
        Command::Replay { journal, profile } => {
            let mut store = local_history().await?;
            let start = Instant::now();
            let progress = if profile {
                store
                    .replay_measured(&journal, |sample| eprintln!("{sample}"))
                    .await?
            } else {
                store.replay(&journal).await?
            };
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
