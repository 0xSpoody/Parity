use anyhow::{Context, Result, ensure};
use clap::Args;
use parity_db::{gateway as g, market_data as m};
use prost::Message;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    task::JoinSet,
    time::timeout,
};
use uuid::Uuid;

const HANDSHAKE: Duration = Duration::from_secs(5);
const END: i64 = i64::MIN;

#[derive(Args, Clone)]
pub struct Benchmark {
    #[arg(long)]
    cert: PathBuf,
    #[arg(long)]
    key: PathBuf,
    #[arg(long, default_value_t = 100)]
    clients: usize,
    #[arg(long, default_value_t = 1024)]
    instruments: usize,
    #[arg(long, default_value_t = 10)]
    subscriptions: usize,
    #[arg(long, default_value_t = 10_000)]
    rate: u64,
    #[arg(long, default_value_t = 20_000)]
    observations: u64,
    #[arg(long, default_value_t = 1)]
    window_ms: u64,
    #[arg(long)]
    adaptive: bool,
    #[arg(long, default_value_t = 1)]
    rounds: usize,
    #[arg(long, default_value_t = 72)]
    hot_percent: u64,
    #[arg(long)]
    mixed: bool,
    #[arg(long)]
    stall: bool,
    #[arg(long)]
    slow: bool,
    #[arg(long)]
    nagle: bool,
}

struct Fixture {
    bindings: Vec<m::Binding>,
    start: OnceLock<Instant>,
    bench: Benchmark,
}

impl Fixture {
    fn keys(&self, index: usize) -> Vec<g::Key> {
        let mut keys = vec![g::Key::new(self.bindings[0], g::Field::Quote)];
        for offset in 0..self.bench.subscriptions - 1 {
            let slot = 1 + (index.wrapping_mul(97) + offset) % (self.bindings.len() - 1);
            keys.push(g::Key::new(self.bindings[slot], g::Field::Quote));
        }
        if self.bench.mixed {
            keys.push(g::Key::new(self.bindings[0], g::Field::Trades));
        }
        keys
    }

    fn due(&self, n: u64) -> Duration {
        Duration::from_nanos((n - 1) * 1_000_000_000 / self.bench.rate)
    }

    fn slot(&self, n: u64) -> usize {
        let x = n.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(11);
        if x % 100 < self.bench.hot_percent {
            0
        } else {
            1 + (x as usize) % (self.bindings.len() - 1)
        }
    }

    fn quote(&self, slot: usize, price: i64, at: Instant, final_marker: bool) -> m::Quote {
        let binding = self.bindings[slot];
        let now = chrono::Utc::now();
        m::Quote {
            source: binding.source,
            instrument: binding.instrument,
            listing: binding.listing,
            catalog_version: binding.catalog_version,
            precision: binding.precision,
            trading_date: Some(now.date_naive()),
            session: Some(1),
            last_price: Some(price),
            last_price_fresh: !final_marker,
            bid: None,
            ask: None,
            best_fresh: false,
            volume: Some(0),
            open_interest: None,
            statistics: m::SessionStats::default(),
            status: Some(m::TradingStatus::Open),
            times: Some(m::Times {
                exchange: None,
                provider: None,
                received_utc: now,
                received: at,
                normalized: at,
            }),
            applied: Some(at),
            freshness: if final_marker {
                m::Freshness::Stale
            } else {
                m::Freshness::Current
            },
            book_synchronized: false,
        }
    }

    fn launch(&self, hub: &g::Hub) -> Result<(Vec<u64>, Vec<u64>, f64)> {
        let start = Instant::now();
        self.start.set(start).unwrap();
        let mut schedule = Vec::new();
        let mut route = Vec::new();
        for n in 1..=self.bench.observations {
            let due = start + self.due(n);
            g::synthetic::wait(due);
            let now = Instant::now();
            if n.is_multiple_of(16) && schedule.len() < 100_000 {
                schedule.push(ns(now.saturating_duration_since(due)));
            }
            let slot = self.slot(n);
            let chosen = self.bindings[slot];
            let quote = self.quote(slot, n as i64, now, false);
            hub.publish(g::Update::Quote(chosen, quote), Some(now))?;
            if self.bench.mixed && n.is_multiple_of(128) {
                hub.publish(
                    g::Update::Trade {
                        binding: self.bindings[0],
                        price: n as i64,
                        quantity: 5,
                        sequence: Some(n),
                        times: quote.times.unwrap(),
                        trading_date: quote.trading_date.unwrap(),
                    },
                    Some(now),
                )?;
            }
            if n.is_multiple_of(16) && route.len() < 100_000 {
                route.push(ns(now.elapsed()));
            }
        }
        let now = Instant::now();
        hub.publish(
            g::Update::Quote(self.bindings[0], self.quote(0, END, now, true)),
            Some(now),
        )?;
        Ok((schedule, route, start.elapsed().as_secs_f64()))
    }
}

#[derive(Default)]
struct ClientSample {
    frames: u64,
    verified: u64,
    required: u64,
    completed: bool,
    latency: Vec<u64>,
    processing: Vec<u64>,
    receipt: Vec<u64>,
}

fn ns(duration: Duration) -> u64 {
    duration.as_nanos() as u64
}

pub(super) fn quantiles(mut samples: Vec<u64>) -> Value {
    samples.sort_unstable();
    let percentile = |rank: usize| {
        samples
            .len()
            .checked_mul(rank)
            .map(|n| n.div_ceil(1000))
            .and_then(|n| n.checked_sub(1))
            .map(|i| samples[i] as f64 / 1000.0)
    };
    json!({"n":samples.len(),"p50_us":percentile(500),"p95_us":percentile(950),"p99_us":percentile(990),
        "p99_9_us":if samples.len()>=1000 {percentile(999)} else {None}, "max_us":percentile(1000)})
}

async fn collect(
    mut dial: g::transport::Dial,
    mut client: g::client::Reference,
    fixture: Arc<Fixture>,
    index: usize,
) -> Result<ClientSample> {
    let mut counts = ClientSample::default();
    if fixture.bench.stall && index == 0 {
        tokio::time::sleep(fixture.due(fixture.bench.observations) + Duration::from_secs(3)).await;
        return Ok(counts);
    }
    let mut last_price = std::collections::HashMap::new();
    let mut trade_count = 0;
    let mut scope = std::collections::HashMap::new();
    for binding in fixture.keys(index) {
        scope.insert(binding.instrument, binding);
    }
    let result = async {
        let slow_budget = fixture.due(fixture.bench.observations) + Duration::from_secs(3);
        let started = Instant::now();
        loop {
            if fixture.bench.slow && index == 0 && started.elapsed() >= slow_budget {
                dial.close().await;
                return Ok(());
            }
            let bytes = timeout(HANDSHAKE, dial.receive())
                .await??
                .context("connection ended before marker")?;
            let received = Instant::now();
            let frame = g::wire::Envelope::decode(bytes.as_ref())?;
            let kind = client.apply(&bytes)?;
            if kind == g::RESYNC {
                return Ok(());
            }
            ensure!(kind == g::UPDATES, "unexpected benchmark envelope");
            counts.frames += 1;
            counts.verified += frame.records.len() as u64;
            let mut terminal = false;
            for record in &frame.records {
                let record = g::wire::Record::decode(record.as_ref())?;
                use g::wire::record::Data;
                match record.data.context("missing data")? {
                    Data::Quote(quote) => {
                        let value = quote.last.context("missing fixture price")?;
                        if value == END {
                            terminal = true;
                            continue;
                        }
                        let age = received.saturating_duration_since(
                            *fixture.start.get().unwrap() + fixture.due(value as u64),
                        );
                        let slot = fixture.slot(value as u64);
                        ensure!(
                            record.key == slot as u32 + 1
                                && scope.contains_key(&fixture.bindings[slot].instrument)
                                && last_price
                                    .insert(record.key, value)
                                    .is_none_or(|previous| value > previous)
                                && quote.volume == Some(0),
                            "invalid fan-out value or scope"
                        );
                        if value.wrapping_add(index as i64).rem_euclid(23) == 0
                            && counts.latency.len() < 256
                        {
                            counts.latency.push(ns(received.elapsed() + age));
                            counts.receipt.push(ns(age));
                            counts.processing.push(ns(received.elapsed()));
                        }
                    }
                    Data::Trade(trade) => {
                        trade_count += 1;
                        ensure!(
                            trade.source_sequence == Some(trade_count * 128)
                                && trade.quantity == 5
                                && trade.price == i64::try_from(trade_count * 128)?,
                            "missing or incorrect reliable trade"
                        );
                        counts.required += 1;
                    }
                    _ => anyhow::bail!("unexpected benchmark record"),
                }
            }
            if terminal {
                ensure!(
                    !fixture.bench.mixed || counts.required == fixture.bench.observations / 128,
                    "incomplete trade coverage"
                );
                counts.completed = true;
                dial.close().await;
                return Ok::<(), anyhow::Error>(());
            }
            if fixture.bench.slow && index == 0 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    }
    .await;
    if let Err(error) = result
        && index < 3
    {
        eprintln!("client {index} incomplete: {error:#}");
    }
    Ok(counts)
}

pub async fn run(args: Benchmark) -> Result<()> {
    ensure!(
        (1..=10_000).contains(&args.clients)
            && (2..=16_384).contains(&args.instruments)
            && (1..=199).contains(&args.subscriptions)
            && args.subscriptions <= args.instruments
            && (1..=1_000_000).contains(&args.rate)
            && (1..=3_000_000).contains(&args.observations)
            && args.observations <= 120 * args.rate
            && (1..=100).contains(&args.rounds)
            && args.hot_percent <= 100
            && args.window_ms <= 20,
        "benchmark limits"
    );
    let tls = g::transport::server_tls(&args.cert, &args.key)?;
    let roots = g::transport::client_tls(&args.cert)?;
    // Random per run and confined to the in-process loopback fixture.
    let token = Arc::new(Uuid::new_v4().simple().to_string());
    for round in 1..=args.rounds {
        let generation = Uuid::new_v4();
        let bindings = (0..args.instruments)
            .map(|i| m::synthetic::binding(i, generation, 1))
            .collect::<Vec<_>>();
        let fixture = Arc::new(Fixture {
            bindings,
            start: OnceLock::new(),
            bench: args.clone(),
        });
        let routes = fixture
            .bindings
            .iter()
            .copied()
            .map(|b| (b, g::Field::Quote, None))
            .chain(
                args.mixed
                    .then(|| (fixture.bindings[0], g::Field::Trades, None)),
            );
        let grant_keys = routes.clone().map(|(b, f, _)| g::Key::new(b, f));
        let hub = g::Hub::new(
            g::Directory::synthetic(generation, Duration::from_secs(300), routes)?,
            g::Limits {
                sessions: args.clients,
                batch_delay: Duration::from_millis(args.window_ms),
                adaptive: args.adaptive,
                ..Default::default()
            },
        )?;
        let grant = g::Grant::isolated(grant_keys, Duration::from_secs(300))?;
        let metrics = Arc::new(g::transport::SocketMetrics::instrumented());
        let lookup = (0..10_000)
            .map(|index| {
                let key = g::Key::new(
                    fixture.bindings[index % fixture.bindings.len()],
                    g::Field::Quote,
                );
                let started = Instant::now();
                let present = hub.contains(std::hint::black_box(key));
                let sample = ns(started.elapsed());
                assert!(present);
                sample
            })
            .collect::<Vec<_>>();
        let server = g::transport::Server {
            hub: hub.clone(),
            identity: Arc::new(g::transport::Identity::new(&token, grant)?),
            tls: tls.clone(),
            limits: g::transport::SocketLimits {
                concurrent: args.clients,
                admissions_per_second: 10_000,
                nodelay: !args.nagle,
                ..Default::default()
            },
            metrics: metrics.clone(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (stop, stop_rx) = watch::channel(false);
        let serving = tokio::spawn(server.serve(listener, stop_rx));
        let (release, mut start) = watch::channel(false);
        let (ready, mut sync) = mpsc::channel(args.clients);
        let mut admitted = Vec::new();
        let mut clients = JoinSet::new();
        let begin = Instant::now();
        #[cfg(feature = "gateway-bench-allocations")]
        let baseline = super::allocations::Counts::read();
        for wave in (0..args.clients).step_by(96) {
            let end = args.clients.min(wave + 96);
            for index in wave..end {
                let (token, roots, fixture, ready, mut start) = (
                    token.clone(),
                    roots.clone(),
                    fixture.clone(),
                    ready.clone(),
                    start.clone(),
                );
                clients.spawn(async move {
                    let begin = Instant::now();
                    let mut dial = match g::transport::Dial::connect(
                        addr,
                        "localhost",
                        &token,
                        roots,
                        HANDSHAKE,
                    )
                    .await
                    {
                        Ok(dial) => dial,
                        Err(error) => {
                            let _ = ready.send(None).await;
                            return Err(error);
                        }
                    };
                    let mut state = g::client::Reference::default();
                    if let Err(error) =
                        g::client::subscribe(&mut dial, &mut state, fixture.keys(index), HANDSHAKE)
                            .await
                    {
                        let _ = ready.send(None).await;
                        return Err(error);
                    }
                    ready.send(Some(ns(begin.elapsed()))).await?;
                    start.wait_for(|ready| *ready).await?;
                    collect(dial, state, fixture, index).await
                });
            }
            for _ in wave..end {
                if let Some(duration) = timeout(HANDSHAKE + HANDSHAKE, sync.recv())
                    .await?
                    .context("ready barrier ended")?
                {
                    admitted.push(duration);
                }
            }
        }
        start.mark_unchanged();
        release.send(true)?;
        let producing = fixture.clone();
        let worker_hub = hub.clone();
        let (schedule, route, producer) =
            tokio::task::spawn_blocking(move || producing.launch(&worker_hub)).await??;
        let (mut completed, mut frames, mut rows, mut required) = (0, 0, 0, 0);
        let (mut e2e, mut processed, mut arrival) = (Vec::new(), Vec::new(), Vec::new());
        while let Some(result) = timeout(Duration::from_secs(15), clients.join_next()).await? {
            if let Ok(sample) = result? {
                completed += usize::from(sample.completed);
                frames += sample.frames;
                rows += sample.verified;
                required += sample.required;
                e2e.extend(
                    sample
                        .latency
                        .into_iter()
                        .take(1_000_000_usize.saturating_sub(e2e.len())),
                );
                processed.extend(
                    sample
                        .processing
                        .into_iter()
                        .take(1_000_000_usize.saturating_sub(processed.len())),
                );
                arrival.extend(
                    sample
                        .receipt
                        .into_iter()
                        .take(1_000_000_usize.saturating_sub(arrival.len())),
                );
            }
        }
        let _ = stop.send(true);
        serving.await??;
        let socket = metrics.timings();
        let sampled_dispatch_late = schedule.iter().filter(|&&n| n > 1_000_000).count();
        #[cfg(feature = "gateway-profile")]
        let profile = Value::Object(
            hub.profile_timings()
                .into_iter()
                .map(|(stage, values)| (stage, quantiles(values)))
                .collect(),
        );
        #[cfg(not(feature = "gateway-profile"))]
        let profile = Value::Null;
        #[cfg(feature = "gateway-bench-allocations")]
        let allocations =
            super::allocations::Counts::read().since(&baseline, begin.elapsed().as_secs_f64());
        #[cfg(not(feature = "gateway-bench-allocations"))]
        let allocations = Value::Null;
        println!(
            "{}",
            json!({"round":round,"clients":args.clients,"admitted":admitted.len(),"completed":completed,
            "failed":args.clients-completed,"offered":args.observations,"offered_rate":args.rate,"producer_seconds":producer,
            "achieved_input_rate":args.observations as f64/producer,"total_seconds":begin.elapsed().as_secs_f64(),
            "instruments":args.instruments,"subscriptions":args.subscriptions,"hot_percent":args.hot_percent,
            "window_ms":args.window_ms,"adaptive":args.adaptive,"nodelay":!args.nagle,"allocations":allocations,
            "mixed":args.mixed,"stall":args.stall,"slow":args.slow,"verified_frames":frames,"verified_rows":rows,"required_verified":required,
            "handshake_snapshot":quantiles(admitted),"scheduling":quantiles(schedule),"projection_routing_enqueue":quantiles(route),
            "sampled_dispatch_over_1ms":sampled_dispatch_late,
            "subscription_lookup":quantiles(lookup),"mailbox_wait":quantiles(socket.queue_ns),
            "received_to_gateway_send":quantiles(socket.projection_age_ns),
            "envelope_encode":quantiles(socket.envelope_encode_ns),"tls_write_flush":quantiles(socket.tls_write_flush_ns),
            "scheduled_to_read":quantiles(arrival),"client_decode_and_verify":quantiles(processed),"scheduled_to_verified":quantiles(e2e),
            "gateway":hub.metrics(),"socket":metrics.report(),"profile":profile,"overflow_samples":hub.overflow_samples()})
        );
    }
    Ok(())
}

pub fn fixture(path: PathBuf, verify_java: bool) -> Result<()> {
    use g::Codec;
    let b = m::synthetic::binding(0, Uuid::from_u128(17), 1);
    let key = g::Key::new(b, g::Field::Quote);
    if verify_java {
        let command = g::Protobuf.decode_command(&std::fs::read(path.join("java-command.bin"))?)?;
        ensure!(
            command
                == g::wire::Command {
                    version: 1,
                    revision: 1,
                    selectors: vec![key.selector()]
                },
            "Java command mismatch"
        );
        println!("Rust verified the generated Java subscription command");
        return Ok(());
    }
    std::fs::create_dir_all(&path)?;
    let frame = g::wire::Envelope {
        version: 1,
        instance: bytes::Bytes::copy_from_slice(Uuid::from_u128(7).as_bytes()),
        connection: bytes::Bytes::copy_from_slice(Uuid::from_u128(8).as_bytes()),
        catalog_generation: bytes::Bytes::copy_from_slice(b.catalog_generation.as_bytes()),
        catalog_version: 1,
        revision: 1,
        kind: g::INITIAL,
        dictionary: vec![g::wire::Dictionary {
            key: 1,
            selector: Some(key.selector()),
            price_scale: 2,
            tick: b.precision.tick,
            step: b.precision.step,
            ..Default::default()
        }],
        records: vec![
            g::wire::Record {
                key: 1,
                data: Some(g::wire::record::Data::Quote(g::wire::Quote {
                    last: Some(0),
                    volume: None,
                    freshness: 2,
                    ..Default::default()
                })),
            }
            .encode_to_vec()
            .into(),
        ],
        ..Default::default()
    };
    std::fs::write(path.join("snapshot.bin"), frame.encode_to_vec())?;
    let wide = g::wire::Wide { high: 1, low: 37 };
    let at = g::wire::Stamp {
        seconds: 1_790_000_000,
        nanos: 859,
    };
    let candle = g::wire::Candlestick {
        start: Some(at.clone()),
        end: Some(g::wire::Stamp {
            seconds: at.seconds + 1,
            nanos: at.nanos,
        }),
        volume: Some(wide),
        observations: u64::from(u32::MAX) + 2,
        trades: Some(0),
        open: 0,
        high: 30,
        low: -50,
        close: -40,
        phase: 3,
        revision: 2,
        ..Default::default()
    };
    let correction = g::wire::Record {
        key: 3,
        data: Some(g::wire::record::Data::Correction(g::wire::Revision {
            start: Some(at),
            revision: 2,
            candle: Some(candle),
        })),
    };
    std::fs::write(path.join("correction.bin"), correction.encode_to_vec())?;
    Ok(())
}
