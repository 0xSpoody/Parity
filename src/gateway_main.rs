use anyhow::{Context, Result, ensure};
use clap::{Args, Parser, Subcommand};
use parity_db::{gateway as g, market_data as m};
use std::{
    fs::File,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::watch, time::timeout};
use uuid::Uuid;

#[cfg(feature = "gateway-bench-allocations")]
#[path = "gateway_cli/allocations.rs"]
mod allocations;
#[path = "gateway_cli/bench.rs"]
mod bench;
#[path = "gateway_cli/identity.rs"]
mod identity;
#[path = "gateway_cli/mobile.rs"]
mod mobile;
#[path = "gateway_cli/soak.rs"]
mod soak;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    operation: Operation,
}

#[derive(Subcommand)]
enum Operation {
    Serve(Serve),
    MobileFixture(mobile::Args),
    MobileIdentity(mobile::IdentityArgs),
    Identity(identity::Args),
    IdentityMigrate,
    Client(Client),
    Benchmark(bench::Benchmark),
    Soak(soak::Soak),
    Fixture {
        path: PathBuf,
        #[arg(long)]
        verify_java: bool,
    },
}

#[derive(Args)]
struct Serve {
    #[arg(long, default_value = "127.0.0.1:8790")]
    listen: SocketAddr,
    #[arg(long)]
    cert: PathBuf,
    #[arg(long)]
    key: PathBuf,
    #[arg(long, default_value_t = 128)]
    instruments: usize,
    #[arg(long, default_value_t = 1000)]
    rate: u32,
    #[arg(long, default_value_t = 60_000)]
    events: u64,
    #[arg(long)]
    replay: Option<PathBuf>,
    #[arg(long)]
    origin: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Args)]
struct Client {
    #[arg(long, default_value = "127.0.0.1:8790")]
    server: SocketAddr,
    #[arg(long, default_value = "localhost")]
    hostname: String,
    #[arg(long)]
    ca: PathBuf,
    #[arg(long, default_value_t = 0)]
    slot: usize,
    #[arg(long)]
    chart: bool,
    #[arg(long)]
    trades: bool,
    #[arg(long, default_value_t = 8)]
    seconds: u64,
    #[arg(long, default_value_t = 3)]
    attempts: usize,
}

fn secret() -> Result<String> {
    std::env::var("PARITY_GATEWAY_SECRET")
        .context("set PARITY_GATEWAY_SECRET for the isolated identity")
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().operation {
        Operation::Serve(args) => serve(args).await,
        Operation::MobileFixture(args) => mobile::run(args).await,
        Operation::MobileIdentity(args) => mobile::run_identity(args).await,
        Operation::Identity(args) => identity::run(args).await,
        Operation::IdentityMigrate => identity::migrate().await,
        Operation::Client(args) => client(args).await,
        Operation::Benchmark(args) => bench::run(args).await,
        Operation::Soak(args) => soak::run(args).await,
        Operation::Fixture { path, verify_java } => bench::fixture(path, verify_java),
    }
}

async fn serve(args: Serve) -> Result<()> {
    let origin = args.origin.unwrap_or_else(chrono::Utc::now);
    let pilot = g::synthetic::Synthetic::new(args.instruments, origin)?;
    let hub = g::Hub::new(pilot.directory()?, g::Limits::default())?;
    let keys = pilot.keys(
        0..args.instruments,
        &[
            g::Field::Quote,
            g::Field::Statistics,
            g::Field::Depth,
            g::Field::Trades,
            g::Field::Candles(g::synthetic::CANDLE_FRAME),
        ],
    );
    let grant = g::Grant::isolated(keys, Duration::from_secs(3600))?;
    let metrics = Arc::new(g::transport::SocketMetrics::default());
    let server = g::transport::Server {
        hub: hub.clone(),
        identity: Arc::new(g::transport::Identity::new(&secret()?, grant)?),
        tls: g::transport::server_tls(&args.cert, &args.key)?,
        limits: Default::default(),
        metrics: metrics.clone(),
    };
    let listen = TcpListener::bind(args.listen).await?;
    let (stop, stopping) = watch::channel(false);
    let served = tokio::spawn(server.serve(listen, stopping));
    let (input, drain) = g::feed(&hub, 8192)?;
    let mut worker = tokio::spawn(drain.run(hub.clone()));
    let got_stop = Arc::new(AtomicBool::new(false));
    let worker_stop = got_stop.clone();
    let producer = tokio::task::spawn_blocking(move || {
        let mut pilot = pilot;
        let keep_running = || !worker_stop.load(Ordering::Acquire);
        match args.replay {
            Some(path) => pilot.run(
                g::synthetic::Replay::new(File::open(path)?)?,
                input.clone(),
                keep_running,
            ),
            None => pilot.run(
                m::synthetic::Synthetic::new(
                    m::synthetic::Config {
                        instruments: args.instruments,
                        rate: args.rate,
                        events: args.events,
                        ..Default::default()
                    },
                    origin.date_naive(),
                    Some(origin),
                )?,
                input.clone(),
                keep_running,
            ),
        }
        .map(|report| (report, input))
    });
    let mut producer = producer;
    tokio::select! {
        result=&mut producer=>{
            match result? {
                Ok((report,_input))=>{
                    println!("{}",serde_json::to_string(&report)?);
                    tokio::select! { _=tokio::signal::ctrl_c()=>(), _=tokio::time::sleep(Duration::from_secs(2))=>(), }
                }
                Err(error)=>{let _=stop.send(true);served.await??;return Err(error);}
            }
        }
        result=&mut worker=>{
            got_stop.store(true,Ordering::Release);
            let _=stop.send(true);
            served.await??;
            producer.await??;
            return result?;
        }
        _=tokio::signal::ctrl_c()=>{
            got_stop.store(true,Ordering::Release);
            producer.await??;
        }
    }
    let _ = stop.send(true);
    served.await??;
    worker.abort();
    println!(
        "{}",
        serde_json::json!({"gateway":hub.metrics(),"socket":metrics.report()})
    );
    Ok(())
}

async fn client(args: Client) -> Result<()> {
    ensure!(
        (1..=500).contains(&args.seconds) && (1..=10).contains(&args.attempts),
        "client limits"
    );
    let token = secret()?;
    let tls = g::transport::client_tls(&args.ca)?;
    let binding = m::synthetic::binding(args.slot, Uuid::nil(), 1);
    let mut keys = vec![
        g::Key::new(binding, g::Field::Quote),
        g::Key::new(binding, g::Field::Statistics),
        g::Key::new(binding, g::Field::Depth),
    ];
    if args.chart {
        keys.push(g::Key::new(
            binding,
            g::Field::Candles(g::synthetic::CANDLE_FRAME),
        ));
    }
    if args.trades {
        keys.push(g::Key::new(binding, g::Field::Trades));
    }
    let stop = Instant::now() + Duration::from_secs(args.seconds);
    let mut total = 0;
    for attempt in 1..=args.attempts {
        if Instant::now() >= stop {
            break;
        }
        let mut state = g::client::Reference::default();
        let connect = g::transport::Dial::connect(
            args.server,
            &args.hostname,
            &token,
            tls.clone(),
            Duration::from_secs(3),
        )
        .await;
        let mut dial = match connect {
            Ok(dial) => dial,
            Err(_) if attempt < args.attempts => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            Err(error) => return Err(error),
        };
        g::client::subscribe(
            &mut dial,
            &mut state,
            keys.iter().copied(),
            Duration::from_secs(3),
        )
        .await?;
        loop {
            let remaining = stop.saturating_duration_since(Instant::now());
            match timeout(remaining, dial.receive()).await {
                Ok(Ok(Some(bytes))) => {
                    if state.apply(&bytes)? == g::RESYNC {
                        break;
                    }
                }
                Ok(Ok(None) | Err(_)) => {
                    state.invalidate();
                    break;
                }
                Err(_) => {
                    dial.close().await;
                    break;
                }
            }
        }
        total += state.received;
        println!(
            "{}",
            serde_json::json!({"attempt":attempt,"records":state.received,"gaps":state.gaps,
            "stale":state.stale.len(),"resync_reason":state.resync_reason,"total_records":total,
            "quotes":state.quotes.len(),"depth":state.depth.len(),"candles":state.candle_count()})
        );
        if Instant::now() < stop {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    Ok(())
}
