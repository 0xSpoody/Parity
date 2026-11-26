//! Deterministic synthetic Phase 2C workloads.
use std::{
    hint::black_box,
    mem::size_of,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, TrySendError},
    },
    thread,
    time::{Duration, Instant},
};

use chrono::{DateTime, TimeDelta, Utc};
use parity_db::{analytics::*, market_data as md};
use serde_json::{Value as Json, json};
use uuid::Uuid;
use wide::i64x4;

const BASE: i64 = 1_769_904_000;
const SECOND: Timeframe = Timeframe::Seconds(1);
const FIVE: Timeframe = Timeframe::Seconds(5);
const FIFTEEN: Timeframe = Timeframe::Seconds(15);

fn uid(value: u128) -> Uuid {
    Uuid::from_u128(value)
}
fn time(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(BASE * 1_000_000 + us).unwrap()
}
fn calendar(two_windows: bool) -> Arc<Calendar> {
    let day = time(0).date_naive();
    let mut windows = vec![Session {
        id: 1,
        volume_session: 1,
        date: day,
        kind: SessionKind::Regular,
        open: time(0),
        close: time(if two_windows {
            60_000_000
        } else {
            43_200_000_000
        }),
    }];
    if two_windows {
        windows.push(Session {
            id: 2,
            volume_session: 2,
            date: day,
            kind: SessionKind::Regular,
            open: time(61_000_000),
            close: time(43_200_000_000),
        });
    }
    Arc::new(Calendar::new(uid(8), 1, "Etc/UTC", day, day, &windows).unwrap())
}
fn binding(i: usize) -> md::Binding {
    md::Binding {
        source: md::Source {
            provider: uid(1),
            dataset: uid(2),
            stream: 0,
        },
        instrument: uid(1000 + i as u128),
        listing: Some(uid(1_000_000 + i as u128)),
        catalog_generation: uid(3),
        catalog_version: 1,
        precision: md::Precision {
            price_scale: 2,
            quantity_scale: 0,
            tick: 1,
            step: 1,
        },
        valid_from: None,
        valid_until: None,
    }
}
fn setup(
    active: usize,
    frames: &[Timeframe],
    candles: usize,
    samples: usize,
    split_session: bool,
) -> (Analytics, Vec<SeriesId>) {
    let limits = Limits {
        series: active,
        frames: frames.len(),
        candles,
        samples,
        page: 2048,
        gaps: 4,
        memory_bytes: 768 * 1024 * 1024,
        ..Limits::default()
    };
    let mut engine = Analytics::new(limits).unwrap();
    let calendar = calendar(split_session);
    let ids = (0..active)
        .map(|i| {
            engine
                .register(SeriesConfig {
                    binding: binding(i),
                    connection: uid(4),
                    calendar: Arc::clone(&calendar),
                    session_kind: SessionKind::Regular,
                    specification: uid(5),
                    method: if i.is_multiple_of(2) {
                        Method::Trades
                    } else {
                        Method::LastPrice
                    },
                    clock: Clock::Exchange,
                    complete_trades: i.is_multiple_of(2),
                    minimum_seconds: 1,
                    frames: frames.to_vec(),
                })
                .unwrap()
        })
        .collect();
    (engine, ids)
}
fn event(
    id: u64,
    at: DateTime<Utc>,
    received: Instant,
    price: i64,
    series: usize,
    conn: Uuid,
) -> Input {
    let value = if series.is_multiple_of(2) {
        Value::Trade { price, quantity: 4 }
    } else {
        Value::Observed {
            price: Some(price),
            cumulative: Some((id / 11) as i64),
        }
    };
    Input {
        id: EventId {
            connection: conn,
            number: id,
        },
        times: md::Times {
            exchange: Some(at),
            provider: None,
            received_utc: at,
            received,
            normalized: received,
        },
        trading_date: at.date_naive(),
        value,
    }
}
fn dist(mut sample: Vec<u64>) -> Json {
    sample.sort_unstable();
    let n = sample.len();
    let index = |p: usize| {
        sample
            .get((n * p).div_ceil(1000).saturating_sub(1))
            .map(|v| *v as f64 / 1000.0)
    };
    json!({"n":n,"p50":index(500),"p95":index(950),"p99":index(990),
        "p999":if n>=1000 {index(999)}else{None},"max":index(1000)})
}
fn us(ns: u128) -> u64 {
    ns as u64
}
fn next(seed: &mut u64) -> u64 {
    *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    *seed
}

struct SignalOnDrop<'a>(&'a AtomicBool);
impl Drop for SignalOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
#[ignore = "release-mode scheduled synthetic candle throughput"]
fn traffic() {
    for (catalog, active, frames) in [
        (10_000, 256, &[SECOND][..]),
        (100_000, 1024, &[SECOND, FIVE, FIFTEEN][..]),
        (250_000, 4096, &[SECOND, FIVE, FIFTEEN][..]),
    ] {
        for rate in [10_000, 50_000, 100_000] {
            run_traffic(catalog, active, frames, rate, rate * 2);
        }
    }
    run_traffic(250_000, 4096, &[SECOND, FIVE, FIFTEEN], 500_000, 125_000);
}

struct Scheduled {
    slot: usize,
    due: Instant,
    input: Input,
}
fn run_traffic(catalog: usize, active: usize, frames: &[Timeframe], rate: u64, events: u64) {
    let bindings = (0..catalog).map(binding).collect::<Vec<_>>();
    let (mut engine, ids) = setup(active, frames, 64, 128, false);
    let reader = engine.reader();
    let (sender, receiver) = mpsc::sync_channel::<Scheduled>(8192);
    let stop = AtomicBool::new(false);
    let queued = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let base = Instant::now() + Duration::from_millis(15);
    let mut received_times = Vec::new();
    let mut scheduled_times = Vec::new();
    let mut wait_times = Vec::new();
    let mut scheduling = Vec::new();
    let mut updates = Vec::new();
    let mut deadline_misses = 0;
    let mut applied = 0;
    let mut end = base;
    let (reader_samples, offered) = thread::scope(|threads| {
        let reader_worker = threads.spawn(|| {
            let mut samples = Vec::new();
            while !stop.load(Ordering::Acquire) {
                let start = Instant::now();
                black_box(reader.latest(ids[0], SECOND).unwrap());
                samples.push(us(start.elapsed().as_nanos()));
                thread::sleep(Duration::from_millis(1));
            }
            samples
        });
        let _signal = SignalOnDrop(&stop);
        let queue_count = &queued;
        let high = &peak;
        let producer = threads.spawn(move || {
            let mut missed = 0u64;
            let mut state = 77;
            let mut full = false;
            for i in 0..events {
                let ns = i * 1_000_000_000 / rate;
                let due = base + Duration::from_nanos(ns);
                let group = base + Duration::from_nanos(ns.div_ceil(200_000) * 200_000);
                while let Some(remaining) = group.checked_duration_since(Instant::now()) {
                    if remaining > Duration::from_millis(3) {
                        thread::sleep(remaining - Duration::from_millis(2));
                    } else {
                        std::hint::spin_loop();
                    }
                }
                if full {
                    missed += 1;
                    continue;
                }
                let n = next(&mut state);
                let universe = if n % 100 < 85 {
                    (active / 100).max(1)
                } else {
                    active
                };
                let slot = ((n >> 32) as usize) % universe;
                let received = Instant::now();
                let input = event(
                    i,
                    time((ns / 1000) as i64),
                    received,
                    1000 + ((n >> 16) % 700) as i64,
                    slot,
                    uid(4),
                );
                let depth = queue_count.fetch_add(1, Ordering::Relaxed) + 1;
                if let Err(err) = sender.try_send(Scheduled { slot, due, input }) {
                    queue_count.fetch_sub(1, Ordering::Relaxed);
                    assert!(matches!(err, TrySendError::Full(_)));
                    missed += 1;
                    full = true;
                } else {
                    high.fetch_max(depth, Ordering::Relaxed);
                }
            }
            missed
        });
        while let Ok(next) = receiver.recv() {
            queued.fetch_sub(1, Ordering::Relaxed);
            let start = Instant::now();
            engine
                .apply(ids[next.slot], bindings[next.slot], next.input)
                .unwrap();
            end = Instant::now();
            deadline_misses +=
                u64::from(end.saturating_duration_since(next.due) >= Duration::from_millis(1));
            if applied % 7 == 0 {
                scheduling.push(us(next
                    .input
                    .times
                    .received
                    .saturating_duration_since(next.due)
                    .as_nanos()));
                wait_times.push(us(start
                    .saturating_duration_since(next.input.times.received)
                    .as_nanos()));
                updates.push(us(end.duration_since(start).as_nanos()));
                received_times.push(us(end
                    .saturating_duration_since(next.input.times.received)
                    .as_nanos()));
                scheduled_times.push(us(end.saturating_duration_since(next.due).as_nanos()));
            }
            applied += 1;
        }
        stop.store(true, Ordering::Release);
        (reader_worker.join().unwrap(), producer.join().unwrap())
    });
    assert_eq!(applied + offered, events);
    if offered > 0 {
        let gap = Gap {
            from: time(0),
            until: time((events * 1_000_000 / rate) as i64),
            kind: GapKind::InputLoss,
        };
        for id in ids {
            engine.gap(id, gap).unwrap();
        }
    }
    let elapsed = end.saturating_duration_since(base).as_secs_f64();
    println!(
        "CANDLE_TRAFFIC {}",
        json!({"catalog":catalog,"active":active,"frames":frames.len(),
        "offered_rate":rate,"offered":events,"applied":applied,"rejected":offered,"missed_1ms":deadline_misses,
        "applied_per_second":applied as f64/elapsed,"elapsed":elapsed,"queue_capacity":8192,"queue_high":peak.load(Ordering::Relaxed),
        "scheduling_us":dist(scheduling),"queue_us":dist(wait_times),"update_us":dist(updates),
        "reception_us":dist(received_times),"scheduled_us":dist(scheduled_times),"reader_us":dist(reader_samples)})
    );
}

#[test]
#[ignore = "release-mode candle operations and chart retrieval"]
fn operations() {
    for frames in [&[SECOND][..], &[SECOND, FIVE, FIFTEEN][..]] {
        let (mut engine, ids) = setup(1, frames, 2048, 2048, false);
        let key = ids[0];
        let reader = engine.reader();
        let mut rollover = Vec::new();
        let mut ordinary = Vec::new();
        engine.coverage(key, time(0)).unwrap();
        for i in 0..1500 {
            let at = time(i as i64 * 1_000_000);
            engine.advance(at).unwrap();
            for repeat in [0, 1, 2] {
                let start = Instant::now();
                engine
                    .apply(
                        key,
                        binding(0),
                        event(i * 3 + repeat, at, start, 100 + repeat as i64, 0, uid(4)),
                    )
                    .unwrap();
                let sample = us(start.elapsed().as_nanos());
                if repeat == 0 {
                    rollover.push(sample);
                } else {
                    ordinary.push(sample);
                }
            }
        }
        let mut lookup = Vec::new();
        let mut range = Vec::new();
        let mut correction = Vec::new();
        for i in 0..1000 {
            let start = Instant::now();
            black_box(reader.latest(key, SECOND).unwrap());
            lookup.push(us(start.elapsed().as_nanos()));
            let start = Instant::now();
            assert_eq!(
                black_box(reader.latest_n(key, SECOND, 1000).unwrap())
                    .candles
                    .len(),
                1000
            );
            range.push(us(start.elapsed().as_nanos()));
            let at = (1475 - i % 15) as i64 * 1_000_000;
            let id = (at as u64 / 1_000_000) * 3 + 1;
            let start = Instant::now();
            let update = event(id, time(at), start, 10000 + i as i64, 0, uid(4));
            engine.correct(key, update.id, Some(update)).unwrap();
            correction.push(us(start.elapsed().as_nanos()));
        }
        let (sink, health) = engine.publication(8192).unwrap();
        let mut publish = Vec::new();
        for i in 0..2000 {
            let start = Instant::now();
            engine
                .apply(
                    key,
                    binding(0),
                    event(5000 + i, time(1_499_000_000), start, 100, 0, uid(4)),
                )
                .unwrap();
            publish.push(us(start.elapsed().as_nanos()));
        }
        let messages = sink.try_iter().count();
        assert_eq!(health.dropped(), 0);
        let (stats_engine, stats_lease) = quote_statistics_fixture();
        let reader = stats_engine.reader();
        let stats = measure(
            || {
                let current = reader.quote(stats_lease, Instant::now()).unwrap();
                black_box(MarketStats::from_quote(current));
            },
            3000,
        );
        println!(
            "CANDLE_OPERATIONS {}",
            json!({"frames":frames.len(),"ordinary_us":dist(ordinary),
            "rollover_us":dist(rollover),"latest_us":dist(lookup),"range_1000_us":dist(range),
            "correction_us":dist(correction),"update_with_handoff_us":dist(publish),"handoffs":messages,
            "read_and_statistics_us":stats})
        );
    }
}

fn quote_statistics_fixture() -> (md::Engine, md::Subscription) {
    let now = Instant::now();
    let terms = binding(0);
    let mut source = md::Engine::new(
        md::FeedAuthorization::synthetic(terms.source).unwrap(),
        terms.catalog_generation,
        terms.catalog_version,
        now + Duration::from_secs(120),
        md::Capabilities {
            sequences: md::SequenceMode::Unsequenced,
            depth: md::DepthMode::None,
            trades: false,
            snapshot_recovery: false,
        },
        md::Policy::default(),
        now,
    )
    .unwrap();
    let lease = source.subscribe(source.connection(), terms, now).unwrap();
    let first = md::Observation::QuoteImage(md::QuoteImage {
        last: 102,
        indicative: false,
        volume: Some(12234),
        interest: Some(0),
        stats: Some(md::SessionStats {
            open: Some(100),
            high: Some(108),
            low: Some(96),
            previous_close: Some(98),
        }),
        details: None,
        depth: None,
    });
    let utc = Utc::now();
    source
        .apply(
            md::Event {
                subscription: lease,
                sequence: None,
                trading_date: utc.date_naive(),
                times: md::Times {
                    exchange: None,
                    provider: None,
                    received_utc: utc,
                    received: now,
                    normalized: now,
                },
                observation: first,
            },
            &mut md::NoConsumer,
        )
        .unwrap();
    let raw = source.reader().quote(lease, Instant::now()).unwrap();
    let stat = MarketStats::from_quote(raw);
    assert_eq!(stat.change_ratio, Some((4, 98)));
    assert_eq!(stat.interest, Some(0));
    let no_change = MarketStats {
        change: Some(0),
        ..stat
    };
    let stale = MarketStats {
        fresh: false,
        ..stat
    };
    assert_eq!(
        Breadth::count([Some(stat), Some(no_change), Some(stale), None]),
        Breadth {
            advancing: 1,
            unchanged: 1,
            unavailable: 2,
            declining: 0
        }
    );
    (source, lease)
}

#[test]
#[ignore = "release-mode continuous aggregation and recovery fixture"]
fn endurance() {
    let seconds = std::env::var("PARITY_ANALYTICS_ENDURANCE_SECONDS")
        .ok()
        .map(|s| s.parse::<u64>().unwrap())
        .unwrap_or(120);
    let (mut engine, ids) = setup(4, &[SECOND, FIVE, FIFTEEN], 256, 1024, true);
    let (rx, health) = engine.publication(8).unwrap();
    let reader = engine.reader();
    let hot = ids[0];
    let start = Instant::now();
    let mut rounds = 0_u64;
    let mut writes = 0_u64;
    let mut corrections = 0_u64;
    let mut replacements = 0_u64;
    let mut sessions = 1_u64;
    let mut sample = Vec::new();
    let mut terms = binding(0);
    let mut conn = uid(4);
    let stop = AtomicBool::new(false);
    let reads = thread::scope(|threads| {
        let worker = threads.spawn(|| {
            let mut reads = 0;
            while !stop.load(Ordering::Acquire) {
                black_box(reader.latest(hot, SECOND).unwrap());
                reads += 1;
                thread::sleep(Duration::from_millis(2));
            }
            reads
        });
        let _signal = SignalOnDrop(&stop);
        while start.elapsed() < Duration::from_secs(seconds) {
            let mark = Instant::now();
            let epoch = if rounds < 20 {
                rounds * 3
            } else {
                rounds * 3 + 1
            };
            if rounds == 20 {
                sessions += 1;
            }
            let base = time(epoch as i64 * 1_000_000);
            engine.advance(base).unwrap();
            let mut last = None;
            for tick in 0..120 {
                let offset = tick * 25_000;
                let at = base + TimeDelta::microseconds(offset);
                let now = Instant::now();
                let input = event(rounds * 120 + tick as u64, at, now, 1234 + tick, 0, conn);
                engine.apply(hot, terms, input).unwrap();
                if tick % 3 == 0 {
                    sample.push(us(now.elapsed().as_nanos()));
                }
                writes += 1;
                last = Some(input);
            }
            if rounds.is_multiple_of(4) {
                let original = last.unwrap();
                let adjusted = Input {
                    value: Value::Trade {
                        price: 1450,
                        quantity: 5,
                    },
                    ..original
                };
                engine.correct(hot, adjusted.id, Some(adjusted)).unwrap();
                corrections += 1;
            }
            if rounds % 8 == 7 {
                replacements += 1;
                terms.catalog_generation = uid(100 + replacements as u128);
                terms.catalog_version += 1;
                conn = uid(500 + replacements as u128);
                engine
                    .reconnect(
                        hot,
                        terms,
                        conn,
                        Gap {
                            from: base + TimeDelta::milliseconds(2975),
                            until: base + TimeDelta::seconds(3),
                            kind: GapKind::Disconnected,
                        },
                    )
                    .unwrap();
            }
            rounds += 1;
            if rounds.is_multiple_of(20) {
                println!(
                    "CANDLE_PROGRESS {}",
                    json!({"elapsed":start.elapsed().as_secs_f64(),
                    "rounds":rounds,"updates":writes,"corrections":corrections,"rebinds":replacements})
                );
            }
            if let Some(remaining) = Duration::from_millis(500).checked_sub(mark.elapsed()) {
                thread::sleep(remaining);
            }
        }
        stop.store(true, Ordering::Release);
        worker.join().unwrap()
    });
    assert_eq!(rx.try_iter().count(), 8);
    assert!(health.needs_snapshot());
    assert!(reader.latest(hot, SECOND).unwrap().is_some());
    engine.stop();
    assert!(reader.latest(hot, SECOND).unwrap().unwrap().2);
    println!(
        "CANDLE_ENDURANCE {}",
        json!({"elapsed":start.elapsed().as_secs_f64(),"rounds":rounds,
        "updates":writes,"corrections":corrections,"rebinds":replacements,"session_windows_seen":sessions,
        "concurrent_reads":reads,"downstream_lost":health.dropped(),"application_us":dist(sample)})
    );
}

#[repr(C)]
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Row {
    time: i64,
    open: i64,
    high: i64,
    low: i64,
    close: i64,
    volume: i64,
}
impl Row {
    fn new(time: i64, value: i64) -> Self {
        Self {
            time,
            open: value,
            high: value,
            low: value,
            close: value,
            volume: 1,
        }
    }
    fn update(&mut self, price: i64) {
        self.high = self.high.max(price);
        self.low = self.low.min(price);
        self.close = price;
        self.volume += 1;
    }
    fn merge(&mut self, tail: Self) {
        self.high = self.high.max(tail.high);
        self.low = self.low.min(tail.low);
        self.close = tail.close;
        self.volume += tail.volume;
    }
}
struct Columns {
    time: Vec<i64>,
    open: Vec<i64>,
    high: Vec<i64>,
    low: Vec<i64>,
    close: Vec<i64>,
    volume: Vec<i64>,
}
impl Columns {
    fn from(rows: &[Row]) -> Self {
        Self {
            time: rows.iter().map(|r| r.time).collect(),
            open: rows.iter().map(|r| r.open).collect(),
            high: rows.iter().map(|r| r.high).collect(),
            low: rows.iter().map(|r| r.low).collect(),
            close: rows.iter().map(|r| r.close).collect(),
            volume: rows.iter().map(|r| r.volume).collect(),
        }
    }
    fn get(&self, i: usize) -> Row {
        Row {
            time: self.time[i],
            open: self.open[i],
            high: self.high[i],
            low: self.low[i],
            close: self.close[i],
            volume: self.volume[i],
        }
    }
    fn update(&mut self, i: usize, price: i64) {
        self.high[i] = self.high[i].max(price);
        self.low[i] = self.low[i].min(price);
        self.close[i] = price;
        self.volume[i] += 1;
    }
}
fn scalar(hi: &[i64], lo: &[i64]) -> (i64, i64) {
    (
        hi.iter().copied().max().unwrap_or(i64::MIN),
        lo.iter().copied().min().unwrap_or(i64::MAX),
    )
}
fn vector(hi: &[i64], lo: &[i64]) -> (i64, i64) {
    let (hi, hi_remainder) = hi.as_chunks::<4>();
    let (lo, lo_remainder) = lo.as_chunks::<4>();
    let max = hi
        .iter()
        .fold(i64x4::MIN, |a, h| a.max(i64x4::new(*h)))
        .reduce_max();
    let min = lo
        .iter()
        .fold(i64x4::MAX, |a, l| a.min(i64x4::new(*l)))
        .reduce_min();
    let (hi_tail, lo_tail) = scalar(hi_remainder, lo_remainder);
    (max.max(hi_tail), min.min(lo_tail))
}
fn rolling_sum(mut prices: impl Iterator<Item = i64> + Clone, width: usize) -> i128 {
    let mut outgoing = prices.clone();
    let mut total = prices.by_ref().take(width).map(i128::from).sum::<i128>();
    let mut result = total;
    for price in prices {
        total += i128::from(price) - i128::from(outgoing.next().unwrap());
        result += total;
    }
    result
}
#[test]
fn scalar_vector_match_signed_extremes_and_tails() {
    let values = [i64::MIN, -800, -1, 1, i64::MAX, -400, 100, 8, -9];
    for len in 0..=values.len() {
        assert_eq!(
            scalar(&values[..len], &values[..len]),
            vector(&values[..len], &values[..len])
        );
    }
    assert_eq!(rolling_sum([2, 4, 6, 8].into_iter(), 2), 30);
}

fn measure(mut run: impl FnMut(), n: usize) -> Json {
    let samples = (0..n)
        .map(|_| {
            let time = Instant::now();
            run();
            us(time.elapsed().as_nanos())
        })
        .collect();
    dist(samples)
}

#[test]
#[ignore = "release-mode layout, vector and aligned hierarchy alternatives"]
fn kernels() {
    const ROWS: usize = 250_000;
    let mut seed = 783;
    let original = (0..ROWS)
        .map(|i| Row::new(i as i64, (next(&mut seed) >> 32) as i32 as i64))
        .collect::<Vec<_>>();
    let mut rows = original.clone();
    let mut columns = Columns::from(&original);
    let indexes = (0..100_000)
        .map(|_| (next(&mut seed) >> 32) as usize % ROWS)
        .collect::<Vec<_>>();
    let aos_update = measure(
        || {
            for &i in black_box(&indexes) {
                rows[i].update(37);
            }
        },
        40,
    );
    let soa_update = measure(
        || {
            for &i in black_box(&indexes) {
                columns.update(i, 37);
            }
        },
        40,
    );
    assert!(rows.iter().enumerate().all(|(i, r)| *r == columns.get(i)));
    let aos_scan = measure(
        || {
            let extremes = black_box(&rows)
                .iter()
                .fold((i64::MIN, i64::MAX), |(hi, lo), r| {
                    (hi.max(r.high), lo.min(r.low))
                });
            black_box(extremes);
        },
        120,
    );
    assert_eq!(
        scalar(&columns.high, &columns.low),
        vector(&columns.high, &columns.low)
    );
    let soa_scan = measure(
        || {
            black_box(scalar(black_box(&columns.high), &columns.low));
        },
        120,
    );
    let vector_scan = measure(
        || {
            black_box(vector(black_box(&columns.high), &columns.low));
        },
        120,
    );
    let bounds = ROWS / 3;
    let aos_range = measure(
        || {
            black_box(black_box(&rows)[bounds..bounds + 1000].to_vec());
        },
        1000,
    );
    let soa_range = measure(
        || {
            black_box(
                (bounds..bounds + 1000)
                    .map(|i| black_box(&columns).get(i))
                    .collect::<Vec<_>>(),
            );
        },
        1000,
    );
    let copy = measure(
        || {
            black_box(Columns::from(black_box(&rows)));
        },
        40,
    );
    let correction_aos = measure(
        || {
            rows[black_box(bounds)].close = 25;
        },
        1000,
    );
    let correction_soa = measure(
        || {
            columns.close[black_box(bounds)] = 25;
        },
        1000,
    );
    let moving_aos = measure(
        || {
            black_box(rolling_sum(black_box(&rows).iter().map(|r| r.close), 30));
        },
        50,
    );
    let moving_soa = measure(
        || {
            black_box(rolling_sum(black_box(&columns.close).iter().copied(), 30));
        },
        50,
    );
    assert_eq!(
        rolling_sum(rows.iter().map(|r| r.close), 30),
        rolling_sum(columns.close.iter().copied(), 30)
    );
    let data = (0..150_000)
        .map(|i| (i / 10, original[i].close))
        .collect::<Vec<_>>();
    assert!(aggregate(&data, false) == aggregate(&data, true));
    let direct = measure(
        || {
            black_box(aggregate(black_box(&data), false));
        },
        50,
    );
    let hierarchical = measure(
        || {
            black_box(aggregate(black_box(&data), true));
        },
        50,
    );
    println!(
        "CANDLE_KERNELS {}",
        json!({"rows":ROWS,"rows_bytes":ROWS*size_of::<Row>(),
        "columns_bytes":6*ROWS*size_of::<i64>(),"avx2_build":cfg!(target_feature="avx2"),
        "random_updates_per_sample":indexes.len(),"aos_update_us":aos_update,"soa_update_us":soa_update,
        "aos_min_max_us":aos_scan,"soa_scalar_us":soa_scan,"soa_simd_us":vector_scan,"aos_range_us":aos_range,
        "soa_range_us":soa_range,"column_conversion_us":copy,"aos_patch_us":correction_aos,"soa_patch_us":correction_soa,
        "aos_rolling_us":moving_aos,"soa_rolling_us":moving_soa,
        "hierarchy_input":data.len(),"independent_us":direct,"hierarchy_us":hierarchical})
    );
}

fn aggregate(samples: &[(usize, i64)], hierarchical: bool) -> [Vec<Row>; 3] {
    let mut levels: [Vec<Row>; 3] =
        std::array::from_fn(|i| Vec::with_capacity(samples.len() / [10, 50, 150][i]));
    for &(second, price) in samples {
        for (i, seconds) in
            [1, 5, 15]
                .into_iter()
                .enumerate()
                .take(if hierarchical { 1 } else { 3 })
        {
            let bucket = (second / seconds * seconds) as i64;
            match levels[i].last_mut().filter(|r| r.time == bucket) {
                Some(previous) => previous.update(price),
                None => levels[i].push(Row::new(bucket, price)),
            }
        }
    }
    if hierarchical {
        let [base, minute, quarter] = &mut levels;
        for (seconds, output) in [(5, minute), (15, quarter)] {
            for &row in base.iter() {
                let bucket = row.time / seconds * seconds;
                match output.last_mut().filter(|r| r.time == bucket) {
                    Some(previous) => previous.merge(row),
                    None => output.push(Row {
                        time: bucket,
                        ..row
                    }),
                }
            }
        }
    }
    levels
}
