use anyhow::{Result, ensure};
use clap::Args;
use parity_db::{gateway as g, market_data as m};
use serde::Serialize;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::watch, task::JoinSet, time::timeout};
use uuid::Uuid;

#[derive(Args)]
pub struct Soak {
    #[arg(long)]
    cert: PathBuf,
    #[arg(long)]
    key: PathBuf,
    #[arg(long, default_value_t = 30)]
    seconds: u64,
    #[arg(long, default_value_t = 60)]
    epoch_seconds: u64,
    #[arg(long, default_value_t = 8)]
    clients: usize,
    #[arg(long, default_value_t = 200)]
    rate: u32,
    #[arg(long)]
    faults: bool,
}

const DEADLINE: Duration = Duration::from_secs(5);
const INSTRUMENTS: usize = 32;

fn selectors(client: usize, shift: usize) -> Vec<g::Key> {
    let all = [0, 1 + (client + shift) % (INSTRUMENTS - 1)];
    let mut keys = Vec::new();
    for slot in all {
        let binding = m::synthetic::binding(slot, Uuid::nil(), 1);
        for field in [g::Field::Quote, g::Field::Depth, g::Field::Statistics] {
            keys.push(g::Key::new(binding, field));
        }
        if slot == 0 {
            for field in [
                g::Field::Candles(g::synthetic::CANDLE_FRAME),
                g::Field::Trades,
            ] {
                keys.push(g::Key::new(binding, field));
            }
        }
    }
    keys
}

#[derive(Default, Serialize)]
struct ClientCheck {
    opened: u64,
    expected_resync: u64,
    establishment_retries: u64,
    transport_ends: u64,
    verification_errors: u64,
    revisions: u64,
    records: u64,
    upstream_controls: u64,
    snapshots_with_candles: u64,
    peak_reconnect_us: u64,
}

struct ClientConfig {
    index: usize,
    address: std::net::SocketAddr,
    secret: Arc<String>,
    trust: Arc<rustls::ClientConfig>,
    shutdown: watch::Receiver<bool>,
}

async fn clients_loop(mut cfg: ClientConfig) -> ClientCheck {
    let mut outcome = ClientCheck::default();
    let mut reattach = Instant::now();
    let mut shift = 0;
    while !*cfg.shutdown.borrow() {
        let mut dial = match g::transport::Dial::connect(
            cfg.address,
            "localhost",
            &cfg.secret,
            cfg.trust.clone(),
            DEADLINE,
        )
        .await
        {
            Ok(dial) => dial,
            Err(_) => {
                outcome.establishment_retries += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let mut ref_client = g::client::Reference::default();
        if g::client::subscribe(
            &mut dial,
            &mut ref_client,
            selectors(cfg.index, shift),
            DEADLINE,
        )
        .await
        .is_err()
        {
            outcome.establishment_retries += 1;
            dial.close().await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        outcome.opened += 1;
        outcome.peak_reconnect_us = outcome
            .peak_reconnect_us
            .max(reattach.elapsed().as_micros() as u64);
        let period = Duration::from_millis(3500 + 73 * cfg.index as u64);
        let mut mutate = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        mutate.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _=cfg.shutdown.changed()=>break,
                _=mutate.tick()=>{
                    shift+=1;
                    if g::client::subscribe(&mut dial,&mut ref_client,selectors(cfg.index,shift),DEADLINE).await.is_err() {
                        if ref_client.resync_reason.is_some() {outcome.expected_resync+=1;}
                        else {outcome.transport_ends+=1;}
                        break;
                    }
                    outcome.revisions+=1;
                }
                received=dial.receive()=>{
                    match received {
                        Ok(Some(bytes))=>match ref_client.apply(&bytes) {
                            Ok(g::RESYNC)=>{outcome.expected_resync+=1;break;},
                            Ok(g::UPDATES)=>(),
                            _=>{outcome.verification_errors+=1;break;},
                        },
                        _=>{outcome.transport_ends+=1;break;}
                    }
                }
            }
        }
        outcome.records += ref_client.received;
        outcome.upstream_controls += ref_client.gaps;
        outcome.snapshots_with_candles += u64::from(ref_client.candle_count() > 0);
        reattach = Instant::now();
        dial.close().await;
    }
    outcome
}

async fn source(
    mut pilot: g::synthetic::Synthetic,
    hub: Arc<g::Hub>,
    seconds: u64,
    rate: u32,
    stop: Arc<AtomicBool>,
    faults: bool,
) -> Result<(
    g::synthetic::SyntheticReport,
    g::FeedSender,
    tokio::task::JoinHandle<Result<()>>,
)> {
    let utc = pilot.origin();
    let (input, drain) = g::feed(&hub, 8192)?;
    let task = tokio::spawn(drain.run(hub));
    let tx = input.clone();
    let report = tokio::task::spawn_blocking(move || {
        let records = m::synthetic::Synthetic::new(
            m::synthetic::Config {
                instruments: INSTRUMENTS,
                rate,
                events: seconds * u64::from(rate),
                gap_every: if faults { u64::from(rate) * 19 } else { 0 },
                disconnect_every: if faults { u64::from(rate) * 31 } else { 0 },
                ..Default::default()
            },
            utc.date_naive(),
            Some(utc),
        )?;
        pilot.run(records, tx, || !stop.load(Ordering::Acquire))
    })
    .await??;
    Ok((report, input, task))
}

pub async fn run(args: Soak) -> Result<()> {
    ensure!(
        (5..=86400).contains(&args.seconds)
            && (5..=180).contains(&args.epoch_seconds)
            && (1..=200).contains(&args.clients)
            && (100..=2000).contains(&args.rate),
        "soak limits"
    );
    let ttl = Duration::from_secs(args.seconds + 60);
    let pilot = g::synthetic::Synthetic::new(INSTRUMENTS, chrono::Utc::now())?;
    let hub = g::Hub::new(
        pilot.directory()?,
        g::Limits {
            sessions: args.clients + 8,
            ..Default::default()
        },
    )?;
    let grant = g::Grant::isolated(
        pilot.keys(
            0..INSTRUMENTS,
            &[
                g::Field::Quote,
                g::Field::Depth,
                g::Field::Statistics,
                g::Field::Trades,
                g::Field::Candles(g::synthetic::CANDLE_FRAME),
            ],
        ),
        ttl,
    )?;
    let secret = Arc::new(Uuid::new_v4().simple().to_string());
    let server = g::transport::Server {
        hub: hub.clone(),
        identity: Arc::new(g::transport::Identity::new(&secret, grant.clone())?),
        tls: g::transport::server_tls(&args.cert, &args.key)?,
        metrics: Arc::new(g::transport::SocketMetrics::default()),
        limits: Default::default(),
    };
    let telemetry = server.metrics.clone();
    let trust = g::transport::client_tls(&args.cert)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (shutdown, signal) = watch::channel(false);
    let mut serving = tokio::spawn(server.serve(listener, signal.clone()));
    let mut readers = JoinSet::new();
    for index in 0..args.clients {
        readers.spawn(clients_loop(ClientConfig {
            index,
            address,
            secret: secret.clone(),
            trust: trust.clone(),
            shutdown: signal.clone(),
        }));
    }

    let stop = Arc::new(AtomicBool::new(false));
    let started = Instant::now();
    let workload = async {
        let mut remaining = args.seconds;
        let mut next = Some(pilot);
        let mut epochs = 0;
        let mut overflows = 0;
        while remaining > 0 {
            let epoch = remaining.min(args.epoch_seconds);
            let pilot = match next.take() {
                Some(initial) => initial,
                None => {
                    let next = g::synthetic::Synthetic::new(INSTRUMENTS, chrono::Utc::now())?;
                    hub.replace(next.directory()?)?;
                    next
                }
            };
            epochs += 1;
            let shed = if args.faults && epochs % 3 == 0 {
                let slow = hub.connect(grant.clone())?;
                let b = m::synthetic::binding(0, Uuid::nil(), 1);
                let key = g::Key::new(b, g::Field::Trades);
                slow.subscribe(g::wire::Command {
                    version: g::VERSION,
                    revision: 1,
                    selectors: vec![key.selector()],
                })
                .map_err(|reason| anyhow::anyhow!("test mailbox setup {reason:?}"))?;
                Some(slow)
            } else {
                None
            };
            let (report, sender, task) = source(
                pilot,
                hub.clone(),
                epoch,
                args.rate,
                stop.clone(),
                args.faults,
            )
            .await?;
            if let Some(slow) = shed
                && slow
                    .poll(true)
                    .is_some_and(|f| f.envelope.reason == g::StatusCode::ClientOverflow as u32)
            {
                overflows += 1;
            }
            remaining -= epoch;
            // Freeze publication at the explicit source boundary. The
            // retired ingress cannot invalidate the next catalog generation.
            drop(sender);
            task.await??;
            #[cfg(feature = "gateway-profile")]
            let profile = serde_json::Value::Object(
                hub.profile_timings()
                    .into_iter()
                    .map(|(name, values)| (name, super::bench::quantiles(values)))
                    .collect(),
            );
            #[cfg(not(feature = "gateway-profile"))]
            let profile = serde_json::Value::Null;
            println!(
                "{}",
                serde_json::json!({"checkpoint":epochs,"scheduled_elapsed":args.seconds-remaining,
                "elapsed_seconds":started.elapsed().as_secs_f64(),"source":report,"gateway":hub.metrics(),
                "socket":telemetry.report(),"forced_overflow_checks":overflows,"profile":profile})
            );
        }
        Ok::<_, anyhow::Error>((epochs, overflows))
    };
    let result = tokio::select! {
        done=workload=>done,
        _=tokio::signal::ctrl_c()=>{
            stop.store(true,Ordering::Release);
            Err(anyhow::anyhow!("soak interrupted"))
        }
        ended=&mut serving=>{
            stop.store(true,Ordering::Release);
            let _=shutdown.send(true);
            ended??;
            anyhow::bail!("soak listener ended early");
        }
    };
    let _ = shutdown.send(true);
    let mut verified = 0;
    let mut errors = 0;
    let mut opens = 0;
    let mut resyncs = 0;
    let mut revisions = 0;
    let mut reconnect = 0;
    let mut admission_retries = 0;
    let mut transport_ends = 0;
    let mut upstream_controls = 0;
    let mut chart_sessions = 0;
    while let Some(client) = timeout(Duration::from_secs(15), readers.join_next()).await? {
        let client = client?;
        verified += client.records;
        errors += client.verification_errors;
        opens += client.opened;
        resyncs += client.expected_resync;
        revisions += client.revisions;
        reconnect = reconnect.max(client.peak_reconnect_us);
        admission_retries += client.establishment_retries;
        transport_ends += client.transport_ends;
        upstream_controls += client.upstream_controls;
        chart_sessions += client.snapshots_with_candles;
    }
    serving.await??;
    let (epochs, overflows) = result?;
    let state = hub.metrics();
    let complete = verified > 0
        && errors == 0
        && state.live_sessions == 0
        && state.retained_bytes == 0
        && (!args.faults || epochs < 3 || overflows > 0);
    println!(
        "{}",
        serde_json::json!({"complete":complete,"elapsed_seconds":started.elapsed().as_secs_f64(),
        "requested_seconds":args.seconds,"clients":args.clients,"epochs":epochs,"opened":opens,"resyncs":resyncs,
        "subscription_revisions":revisions,"verified_records":verified,"verification_errors":errors,
        "max_reconnect_us":reconnect,"forced_overflow_checks":overflows,"gateway":state,"socket":telemetry.report(),
        "admission_retries":admission_retries,"transport_ends":transport_ends,"upstream_controls":upstream_controls,
        "connections_with_candles":chart_sessions})
    );
    ensure!(complete, "soak verification incomplete");
    Ok(())
}
