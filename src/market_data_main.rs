use std::{
    fs::{File, OpenOptions},
    hash::{DefaultHasher, Hash, Hasher},
    io::{BufReader, BufWriter},
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use chrono::{NaiveDate, Utc};
use clap::{Args, Parser, Subcommand};
use parity_db::market_data::{self as md, synthetic::*};
use serde_json::{Value, json};

#[derive(Parser)]
#[command(about = "Parity offline synthetic market-data verification")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Process a deterministic synthetic feed.
    Synthetic {
        #[command(flatten)]
        workload: Workload,
        #[command(flatten)]
        run: Run,
    },
    /// Write a bounded synthetic capture. The path must not already exist.
    Capture {
        #[command(flatten)]
        workload: Workload,
        #[arg(long)]
        output: PathBuf,
    },
    /// Replay a local PAR2 synthetic capture with optional original relative pacing.
    Replay {
        #[arg(long)]
        file: PathBuf,
        #[arg(long, default_value_t = 10_000)]
        instruments: usize,
        #[command(flatten)]
        run: Run,
    },
}

#[derive(Args)]
struct Workload {
    #[arg(long, default_value_t = 10_000)]
    instruments: usize,
    #[arg(long, default_value_t = 100_000)]
    rate: u32,
    #[arg(long, default_value_t = 100_000)]
    events: u64,
    #[arg(long, default_value_t = 88)]
    seed: u64,
    #[arg(long, default_value_t = 85)]
    hot_share: u8,
    #[arg(long, default_value_t = 25)]
    trade_share: u8,
    #[arg(long, default_value_t = 16)]
    depth_every: u64,
    #[arg(long, default_value_t = 0)]
    duplicate_every: u64,
    #[arg(long, default_value_t = 0)]
    reorder_every: u64,
    #[arg(long, default_value_t = 0)]
    gap_every: u64,
    #[arg(long, default_value_t = 0)]
    disconnect_every: u64,
}

impl Workload {
    fn source(&self) -> Result<Synthetic> {
        Ok(Synthetic::new(
            Config {
                instruments: self.instruments,
                rate: self.rate,
                seed: self.seed,
                events: self.events,
                hot_share: self.hot_share,
                trade_share: self.trade_share,
                depth_every: self.depth_every,
                duplicate_every: self.duplicate_every,
                reorder_every: self.reorder_every,
                gap_every: self.gap_every,
                disconnect_every: self.disconnect_every,
            },
            NaiveDate::from_ymd_opt(2026, 11, 25).expect("fixture date"),
            None,
        )?)
    }
}

#[derive(Args)]
struct Run {
    #[arg(long)]
    paced: bool,
    #[arg(long, default_value_t = 8192)]
    queue: usize,
    #[arg(long,default_value_t=7,value_parser=clap::value_parser!(u64).range(1..=10000))]
    sample_every: u64,
    #[arg(long)]
    reader: bool,
    /// Allows tests to capture explicitly rejected and discarded events.
    #[arg(long)]
    expect_overload: bool,
}

#[derive(Default)]
struct Digest {
    state: DefaultHasher,
    events: u64,
}
impl md::Consumer for Digest {
    fn consume(&mut self, binding: md::Binding, event: &md::Event<'_>, _: Instant) -> bool {
        binding.instrument.hash(&mut self.state);
        binding.listing.hash(&mut self.state);
        event.sequence.hash(&mut self.state);
        event.trading_date.hash(&mut self.state);
        event.observation.hash(&mut self.state);
        self.events += 1;
        true
    }
}

fn ns(start: Instant, stop: Instant) -> u64 {
    stop.saturating_duration_since(start).as_nanos() as u64
}

fn distribution(mut ns: Vec<u64>) -> Value {
    ns.sort_unstable();
    if ns.is_empty() {
        return json!({"samples":0});
    }
    let percentile = |p: usize| ns[(ns.len() * p).div_ceil(100) - 1] as f64 / 1_000.0;
    json!({"samples":ns.len(),"p50_us":percentile(50),"p95_us":percentile(95),"p99_us":percentile(99),"max_us":percentile(100)})
}

#[derive(Default)]
struct Samples {
    decode: Vec<u64>,
    normalization: Vec<u64>,
    queue: Vec<u64>,
    apply: Vec<u64>,
    depth_snapshot: Vec<u64>,
    depth_update: Vec<u64>,
    simple: Vec<u64>,
    handoff: Vec<u64>,
    reception: Vec<u64>,
    dispatch_delay: Vec<u64>,
    complete: Vec<u64>,
}

impl Samples {
    fn record(&mut self, t: StageTimes, dispatch_at: Instant, scheduled: Instant) {
        if self.apply.len() >= 100_000 {
            return;
        }
        self.decode.push(t.decode_ns);
        self.normalization.push(t.normalize_ns);
        self.queue.push(t.queue_ns);
        self.apply.push(t.apply_ns);
        match t.class {
            OperationClass::DepthSnapshot => self.depth_snapshot.push(t.apply_ns),
            OperationClass::DepthUpdate => self.depth_update.push(t.apply_ns),
            OperationClass::Simple => self.simple.push(t.apply_ns),
        }
        self.handoff.push(t.handoff_ns);
        self.reception.push(t.reception_to_apply_ns);
        let delay = ns(scheduled, dispatch_at);
        self.dispatch_delay.push(delay);
        self.complete.push(delay + t.reception_to_apply_ns);
    }
    fn report(self) -> Value {
        json!({"decode":distribution(self.decode),"normalize":distribution(self.normalization),
            "queue_wait":distribution(self.queue),"apply":distribution(self.apply),
            "depth_snapshot":distribution(self.depth_snapshot),"depth_update":distribution(self.depth_update),
            "simple_apply":distribution(self.simple),"downstream_handoff":distribution(self.handoff),
            "reception_to_apply":distribution(self.reception),"scheduling_delay":distribution(self.dispatch_delay),
            "scheduled_to_apply":distribution(self.complete)})
    }
}

struct Scheduled {
    frame: md::Frame<FRAME_BYTES>,
    due: Instant,
}

fn timed(record: &Record, base: Instant) -> Result<Scheduled> {
    let utc = Utc::now();
    let received = Instant::now();
    Ok(Scheduled {
        frame: md::Frame::new(record.bytes(), utc, received)?,
        due: base + record.due,
    })
}

fn wait_until(due: Instant) {
    while let Some(remaining) = due.checked_duration_since(Instant::now()) {
        if remaining > Duration::from_millis(3) {
            std::thread::sleep(remaining - Duration::from_millis(2));
        } else {
            std::hint::spin_loop();
        }
    }
}

fn observe(
    session: &mut Session,
    frame: &Scheduled,
    digest: &mut Digest,
    samples: &mut Samples,
    every: u64,
) {
    if let Ok(Some(times)) = session.on_frame(&frame.frame, digest)
        && session
            .engine
            .metrics()
            .applied
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .rotate_left(21)
            .is_multiple_of(every)
    {
        samples.record(times, frame.frame.received, frame.due);
    }
}

fn run(mut source: impl Records + Send, instruments: usize, run: Run) -> Result<()> {
    anyhow::ensure!(
        run.paced || !run.reader && !run.expect_overload,
        "reader and overload runs require pacing"
    );
    let start = Instant::now();
    let mut session = Session::new(instruments, start, md::Policy::default())?;
    let subscribe_ms = start.elapsed().as_secs_f64() * 1_000.0;
    let reader = session.engine.reader();
    let read_key = session
        .subscription(0)
        .context("fixture has no quote reader key")?;
    let mut digest = Digest::default();
    let mut samples = Samples::default();
    let base = Instant::now() + Duration::from_millis(2);
    let mut offered = 0u64;
    let stop = AtomicBool::new(false);
    let mut error = None;
    let mut quote_samples = Vec::new();
    let queued = if run.paced {
        let (input, output) = md::bounded_ingress(&session.engine, run.queue)?;
        let result = std::thread::scope(|threads| {
            let quote = run.reader.then(|| {
                threads.spawn(|| {
                    let mut values = Vec::new();
                    while !stop.load(Ordering::Acquire) {
                        let at = Instant::now();
                        std::hint::black_box(reader.quote(read_key, at));
                        values.push(ns(at, Instant::now()));
                        if values.len() >= 10_000 {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    values
                })
            });
            let producer = threads.spawn(move || -> Result<u64> {
                let mut count = 0;
                while let Some(record) = source.next_capture()? {
                    // Group at the end of each 200 µs slot. Its scheduling
                    // delay is charged back to the original per-frame due time.
                    let rounded = (record.due.as_nanos() as u64).div_ceil(200_000) * 200_000;
                    wait_until(base + Duration::from_nanos(rounded));
                    count += 1;
                    let event = timed(&record, base)?;
                    // Continue the offered schedule after explicit overload
                    // so rejected traffic remains visible in the report.
                    let _ = input.try_push(event);
                }
                input.close();
                Ok(count)
            });
            loop {
                match output.receive(session.transport_timeout()) {
                    Ok(Some(frame)) => observe(
                        &mut session,
                        &frame,
                        &mut digest,
                        &mut samples,
                        run.sample_every,
                    ),
                    Ok(None) => {
                        session.engine.poll_timeout(Instant::now());
                    }
                    Err(md::Fault::Closed) => break,
                    Err(fault) => {
                        error = Some(fault);
                        break;
                    }
                }
            }
            stop.store(true, Ordering::Release);
            if let Some(quote) = quote {
                quote_samples = quote.join().expect("sampled quote reader");
            }
            (
                producer.join().expect("synthetic producer"),
                output.report(),
            )
        });
        offered = result.0?;
        Some(result.1)
    } else {
        while let Some(record) = source.next_capture()? {
            offered += 1;
            let mut frame = timed(&record, base)?;
            frame.due = frame.frame.received;
            observe(
                &mut session,
                &frame,
                &mut digest,
                &mut samples,
                run.sample_every,
            );
        }
        None
    };
    let duration = base.elapsed();
    let health = session.engine.health();
    let memory = session.engine.footprint();
    session.engine.stop();
    println!(
        "{}",
        json!({"fixture":true,"instruments":instruments,"catalog_version":health.catalog_version,
        "products":Product::ALL[..instruments.min(Product::ALL.len())],"paced":run.paced,"sample_every":run.sample_every,
        "offered_frames":offered,"duration_seconds":duration.as_secs_f64(),"subscribe_ms":subscribe_ms,
        "applied_per_second":session.engine.metrics().applied as f64/duration.as_secs_f64(),
        "metrics":session.engine.metrics(),"decoder":session.diagnostics,"queue":queued,"market_state":memory,
        "final_connection_status":health.status,"continuity_lost":health.continuity_lost,
        "digest":format!("{:016x}",digest.state.finish()),"observations":digest.events,
        "latency":samples.report(),"concurrent_quote_lookup":distribution(quote_samples)})
    );
    anyhow::ensure!(error.is_none(), "synthetic consumer lagged or stopped");
    anyhow::ensure!(
        queued.is_none_or(|q| q.failed == run.expect_overload),
        "unexpected ingress overload outcome"
    );
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Synthetic {
            workload,
            run: settings,
        } => run(workload.source()?, workload.instruments, settings),
        Command::Capture { workload, output } => {
            let feed = workload.source()?;
            let file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(output)?;
            let mut writer = ReplayWriter::new(BufWriter::new(file))?;
            for record in feed {
                writer.write(&record)?;
            }
            writer.finish()?;
            Ok(())
        }
        Command::Replay {
            file,
            instruments,
            run: settings,
        } => run(
            Replay::new(BufReader::new(File::open(file)?))?,
            instruments,
            settings,
        ),
    }
}
