use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use parity_db::{analytics::*, market_data as md};
use uuid::Uuid;

const ONE: Timeframe = Timeframe::Seconds(1);
const FIVE: Timeframe = Timeframe::Seconds(5);

fn uid(n: u128) -> Uuid {
    Uuid::from_u128(n)
}
fn t(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_769_904_000 + seconds, 0).unwrap() // 2026-02-01 00:00 UTC
}
fn day() -> NaiveDate {
    t(0).date_naive()
}
fn regular(id: u32, group: u32, date: NaiveDate, open: i64, close: i64) -> Session {
    Session {
        id,
        volume_session: group,
        date,
        kind: SessionKind::Regular,
        open: t(open),
        close: t(close),
    }
}
fn cal() -> Arc<Calendar> {
    Arc::new(
        Calendar::new(
            uid(10),
            1,
            "Etc/UTC",
            day(),
            day() + TimeDelta::days(40),
            &[
                regular(1, 1, day(), 0, 60),
                regular(2, 1, day(), 90, 115),
                regular(3, 2, day() + TimeDelta::days(1), 86400, 86500),
            ],
        )
        .unwrap(),
    )
}
fn terms() -> md::Binding {
    md::Binding {
        source: md::Source {
            provider: uid(1),
            dataset: uid(2),
            stream: 0,
        },
        instrument: uid(3),
        listing: Some(uid(4)),
        catalog_generation: uid(5),
        catalog_version: 1,
        precision: md::Precision::new(2, 0, md::Decimal::new(1, 2), md::Decimal::new(1, 0))
            .unwrap(),
        valid_from: None,
        valid_until: None,
    }
}
fn config(method: Method, frames: Vec<Timeframe>) -> SeriesConfig {
    let mut binding = terms();
    if matches!(method, Method::Index | Method::Reference) {
        binding.listing = None;
    }
    SeriesConfig {
        binding,
        connection: uid(7),
        calendar: cal(),
        session_kind: SessionKind::Regular,
        specification: uid(8),
        method,
        clock: Clock::Exchange,
        complete_trades: method == Method::Trades,
        minimum_seconds: 1,
        frames,
    }
}
fn input(id: u64, time: i64, value: Value) -> Input {
    let local = Instant::now();
    Input {
        id: EventId {
            connection: uid(7),
            number: id,
        },
        times: md::Times {
            exchange: Some(t(time)),
            provider: None,
            received_utc: t(time),
            received: local,
            normalized: local,
        },
        trading_date: t(time).date_naive(),
        value,
    }
}
fn trade(id: u64, time: i64, price: i64, quantity: i64) -> Input {
    input(id, time, Value::Trade { price, quantity })
}
fn quote(id: u64, time: i64, price: Option<i64>, cumulative: Option<i64>) -> Input {
    input(id, time, Value::Observed { price, cumulative })
}

#[test]
fn sorted_oracle_matches_randomized_duplicate_late_and_corrected_trades() {
    let mut a = Analytics::new(Limits::default()).unwrap();
    let frames = [ONE, FIVE, Timeframe::Seconds(15)];
    let series = a.register(config(Method::Trades, frames.to_vec())).unwrap();
    a.coverage(series, t(0)).unwrap();
    let reader = a.reader();
    let mut rng = 14_u64;
    let mut truth = BTreeMap::new();
    for id in 0..360 {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        let second = ((rng >> 40) % 57) as i64;
        let price = ((rng >> 24) % 500) as i64 - 160;
        let qty = ((rng >> 11) % 80) as i64 + 1;
        let event = trade(id, second, price, qty);
        a.apply(series, terms(), event).unwrap();
        assert_eq!(a.apply(series, terms(), event), Err(Error::Duplicate));
        truth.insert(id, (second, price, qty));
    }
    for id in (0..360).step_by(7) {
        let old = truth.remove(&id).unwrap();
        let replacement = (id % 2 == 0).then(|| trade(id, (old.0 + 13) % 57, -1000 - id as i64, 2));
        if let Some(event) = replacement {
            let Value::Trade { price, quantity } = event.value else {
                unreachable!()
            };
            truth.insert(
                id,
                (
                    (event.times.exchange.unwrap() - t(0)).num_seconds(),
                    price,
                    quantity,
                ),
            );
        }
        a.correct(
            series,
            EventId {
                connection: uid(7),
                number: id,
            },
            replacement,
        )
        .unwrap();
    }
    a.advance(t(60)).unwrap();
    for frame in frames {
        let Timeframe::Seconds(width) = frame else {
            unreachable!()
        };
        let mut buckets: BTreeMap<i64, Vec<_>> = BTreeMap::new();
        for (&id, &(second, price, qty)) in &truth {
            buckets
                .entry(second / width as i64 * width as i64)
                .or_default()
                .push((second, id, price, qty));
        }
        let batch = reader.latest_n(series, frame, 100).unwrap();
        assert_eq!(batch.candles.len(), buckets.len());
        for (actual, (start, mut entries)) in batch.candles.iter().zip(buckets) {
            entries.sort();
            let expected = Ohlc {
                open: entries.first().unwrap().2,
                close: entries.last().unwrap().2,
                high: entries.iter().map(|e| e.2).max().unwrap(),
                low: entries.iter().map(|e| e.2).min().unwrap(),
            };
            assert_eq!(actual.interval.start, t(start));
            assert_eq!(actual.prices, expected);
            assert_eq!(
                actual.volume.confirmed,
                Some(entries.iter().map(|e| i128::from(e.3)).sum())
            );
            assert_eq!(actual.trade_count, Some(entries.len() as u64));
        }
    }
}

#[test]
fn cumulative_volume_deltas_are_attributable_only_within_the_same_bucket() {
    let mut a = Analytics::new(Limits::default()).unwrap();
    let s = a
        .register(config(Method::LastPrice, vec![ONE, FIVE]))
        .unwrap();
    let r = a.reader();
    let q = |n, m, p, v| quote(n, m, Some(p), Some(v));
    for e in [
        q(1, 0, 100, 700),
        q(2, 0, 105, 720),
        q(3, 1, 99, 750),
        q(4, 1, 101, 750),
        q(5, 5, 110, 765),
    ] {
        a.apply(s, terms(), e).unwrap();
    }
    let rows = r.latest_n(s, ONE, 20).unwrap();
    assert_eq!(
        rows.candles
            .iter()
            .map(|c| c.volume.confirmed)
            .collect::<Vec<_>>(),
        [Some(20), Some(0), None]
    );
    assert_eq!(rows.candles[1].observations, 2);
    assert_eq!(rows.candles[1].trade_count, None);
    assert!(
        rows.candles
            .iter()
            .all(|c| !c.volume.complete && !c.quality.complete)
    );
    assert_eq!(
        r.latest_n(s, FIVE, 20).unwrap().candles[0].volume.confirmed,
        Some(50)
    );
    assert!(
        rows.gaps
            .iter()
            .any(|g| g.kind == GapKind::UnattributedVolume)
    );
    a.correct(
        s,
        EventId {
            connection: uid(7),
            number: 2,
        },
        Some(q(2, 0, 104, 725)),
    )
    .unwrap();
    assert_eq!(
        r.latest_n(s, ONE, 20).unwrap().candles[0].volume.confirmed,
        Some(25)
    );
    assert_eq!(
        r.latest_n(s, FIVE, 20).unwrap().candles[0].volume.confirmed,
        Some(50)
    );
    assert_eq!(
        a.apply(s, terms(), q(6, 6, 111, 740)),
        Err(Error::InvalidValue)
    );
    let old = terms();
    let mut new = old;
    new.catalog_generation = uid(50);
    new.catalog_version = 2;
    a.reconnect(
        s,
        new,
        uid(70),
        Gap {
            from: t(6),
            until: t(8),
            kind: GapKind::Disconnected,
        },
    )
    .unwrap();
    assert!(r.latest(s, FIVE).unwrap().unwrap().2);
    assert_eq!(
        a.apply(s, old, q(7, 8, 112, 25000)),
        Err(Error::InvalidScope)
    );
    let mut first = q(7, 8, 112, 25000);
    first.id.connection = uid(70);
    a.apply(s, new, first).unwrap();
    assert_eq!(r.latest(s, ONE).unwrap().unwrap().1.volume.confirmed, None);
    let mut tomorrow = q(8, 86400, 100, 6);
    tomorrow.id.connection = uid(70);
    a.apply(s, new, tomorrow).unwrap();
    assert_eq!(r.latest(s, ONE).unwrap().unwrap().1.volume.confirmed, None);
    let mut change = new;
    change.precision.price_scale = 3;
    assert_eq!(
        a.reconnect(
            s,
            change,
            uid(75),
            Gap {
                from: t(86500),
                until: t(86501),
                kind: GapKind::Disconnected
            }
        ),
        Err(Error::InvalidScope)
    );
    change.instrument = uid(44);
    assert_eq!(a.apply(s, change, tomorrow), Err(Error::InvalidScope));
}

#[test]
fn half_open_calendar_clips_intraday_and_uses_trading_date_for_overnight() {
    let c = cal();
    assert_eq!(
        c.interval(SessionKind::Regular, t(5), FIVE).unwrap().start,
        t(5)
    );
    assert!(c.interval(SessionKind::Regular, t(60), ONE).is_none());
    let tail = c
        .interval(SessionKind::Regular, t(114), Timeframe::Seconds(30))
        .unwrap();
    assert_eq!((tail.start, tail.end, tail.clipped), (t(90), t(115), true));
    assert_eq!(
        c.interval(SessionKind::Regular, t(10), Timeframe::Daily),
        c.interval(SessionKind::Regular, t(100), Timeframe::Daily)
    );
    assert_ne!(
        c.interval(SessionKind::Regular, t(10), Timeframe::Weekly),
        c.interval(SessionKind::Regular, t(86401), Timeframe::Weekly)
    );
    assert_eq!(
        c.interval(SessionKind::Regular, t(10), Timeframe::Monthly),
        c.interval(SessionKind::Regular, t(86401), Timeframe::Monthly)
    );
    assert_eq!(
        c.intervals(SessionKind::Regular, t(50), t(95), FIVE, 5)
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        c.intervals(SessionKind::Regular, t(0), t(60), ONE, 3),
        Err(Error::Limit)
    );
    let night = Calendar::new(
        uid(11),
        2,
        "Asia/Kolkata",
        day(),
        day() + TimeDelta::days(35),
        &[
            regular(10, 1, day(), 86000, 87000),
            regular(11, 2, day() + TimeDelta::days(1), 90000, 90300),
            Session {
                kind: SessionKind::Auction,
                ..regular(12, 3, day() + TimeDelta::days(1), 90300, 90305)
            },
        ],
    )
    .unwrap();
    assert_eq!(
        night
            .interval(SessionKind::Regular, t(86600), Timeframe::Daily)
            .unwrap()
            .trading_date,
        day()
    );
    assert!(!night.is_open(SessionKind::Regular, t(90300)));
    assert!(night.is_open(SessionKind::Auction, t(90300)));
    assert!(!night.is_open(SessionKind::Regular, t(172800)));
}

#[test]
fn watermark_closes_quiet_candles_and_corrections_send_tombstones() {
    let mut a = Analytics::new(Limits::default()).unwrap();
    let s = a.register(config(Method::Trades, vec![ONE, FIVE])).unwrap();
    let r = a.reader();
    a.coverage(s, t(0)).unwrap();
    let (rx, delivery) = a.publication(32).unwrap();
    a.apply(s, terms(), trade(1, 0, 10, i64::MAX)).unwrap();
    a.apply(s, terms(), trade(2, 0, 30, i64::MAX)).unwrap();
    let first = r.latest(s, ONE).unwrap().unwrap().1;
    assert_eq!(first.volume.confirmed, Some(i128::from(i64::MAX) * 2));
    a.advance(t(1)).unwrap();
    assert_eq!(
        r.latest(s, ONE).unwrap().unwrap().1.phase,
        Phase::Provisional
    );
    a.advance(t(5)).unwrap();
    assert_eq!(r.latest(s, ONE).unwrap().unwrap().1.phase, Phase::Final);
    assert_eq!(
        r.missing(s, ONE, t(2)).unwrap(),
        Some(EmptyInterval::NoTrades)
    );
    a.correct(
        s,
        EventId {
            connection: uid(7),
            number: 2,
        },
        None,
    )
    .unwrap();
    for f in [ONE, FIVE] {
        assert_eq!(r.latest(s, f).unwrap().unwrap().1.prices.high, 10);
    }
    a.correct(
        s,
        EventId {
            connection: uid(7),
            number: 1,
        },
        None,
    )
    .unwrap();
    assert!(r.latest(s, ONE).unwrap().is_none());
    assert!(
        rx.try_iter()
            .any(|n| matches!(n, Notice::Corrected(_, None, _)))
    );
    assert_eq!(delivery.dropped(), 0);
    assert_eq!(
        r.missing(s, ONE, t(70)).unwrap(),
        Some(EmptyInterval::Closed)
    );
}

#[test]
fn limits_source_quality_gaps_and_concurrent_pagination() {
    let limits = Limits {
        samples: 2,
        candles: 10,
        page: 5,
        gaps: 2,
        ..Limits::default()
    };
    assert!(matches!(
        Analytics::new(Limits {
            memory_bytes: 1,
            ..limits
        }),
        Err(Error::Limit)
    ));
    let mut a = Analytics::new(limits).unwrap();
    let mut cfg = config(Method::Trades, vec![ONE, FIVE]);
    cfg.clock = Clock::ExchangeOrReception;
    let s = a.register(cfg).unwrap();
    let r = a.reader();
    let (notices, health) = a.publication(1).unwrap();
    let mut first = trade(1, 0, 100, 3);
    first.times.exchange = None;
    a.apply(s, terms(), first).unwrap();
    assert_eq!(
        r.latest(s, ONE).unwrap().unwrap().1.quality.time,
        TimeQuality::Reception
    );
    for i in 1..4 {
        a.apply(s, terms(), trade(i + 1, i as i64, 100 + i as i64, 3))
            .unwrap();
    }
    assert!(health.needs_snapshot());
    assert_eq!(notices.try_iter().count(), 1);
    assert_eq!(
        a.correct(
            s,
            EventId {
                connection: uid(7),
                number: 3
            },
            None
        ),
        Err(Error::Unresolved)
    );
    let batch = r.latest_n(s, ONE, 2).unwrap();
    let cursor = batch.next.unwrap();
    assert_eq!(
        r.range(
            s,
            ONE,
            DateTime::<Utc>::MIN_UTC,
            DateTime::<Utc>::MAX_UTC,
            2,
            Some(cursor)
        )
        .unwrap()
        .candles
        .len(),
        2
    );
    let stop = AtomicBool::new(false);
    std::thread::scope(|threads| {
        let worker = threads.spawn(|| {
            let mut reads = 0;
            while !stop.load(Ordering::Acquire) || reads == 0 {
                let batch = r.latest_n(s, ONE, 5).unwrap();
                assert!(
                    batch
                        .candles
                        .windows(2)
                        .all(|w| w[0].interval.start < w[1].interval.start)
                );
                assert!(batch.candles.iter().all(|c| c.revision <= batch.edition));
                reads += 1;
            }
            reads
        });
        for i in 4..25 {
            a.advance(t(i)).unwrap();
            a.apply(s, terms(), trade(i as u64 + 1, i, 100, 2)).unwrap();
        }
        stop.store(true, Ordering::Release);
        assert!(worker.join().unwrap() > 0);
    });
    assert!(matches!(
        r.range(
            s,
            ONE,
            DateTime::<Utc>::MIN_UTC,
            DateTime::<Utc>::MAX_UTC,
            2,
            Some(cursor)
        ),
        Err(Error::StaleCursor)
    ));
    assert!(!r.freshness(s, t(35), TimeDelta::seconds(3)).unwrap());
    assert_eq!(
        r.missing(s, ONE, t(0)).unwrap(),
        Some(EmptyInterval::OutsideRetention)
    );
}

#[test]
fn normalized_market_stream_feeds_separate_trade_and_quote_series() {
    let mut a = Analytics::new(Limits::default()).unwrap();
    let now = Instant::now();
    let mut md_engine = md::Engine::new(
        md::FeedAuthorization::synthetic(terms().source).unwrap(),
        terms().catalog_generation,
        1,
        now + Duration::from_secs(120),
        md::Capabilities {
            sequences: md::SequenceMode::Stream,
            depth: md::DepthMode::None,
            trades: true,
            snapshot_recovery: true,
        },
        md::Policy::default(),
        now,
    )
    .unwrap();
    let connection = md_engine.connection();
    let lease = md_engine.subscribe(connection, terms(), now).unwrap();
    let mut t_cfg = config(Method::Trades, vec![FIVE]);
    t_cfg.connection = connection;
    let mut q_cfg = config(Method::LastPrice, vec![FIVE]);
    q_cfg.connection = connection;
    let trades = a.register(t_cfg).unwrap();
    let quotes = a.register(q_cfg).unwrap();
    let (tx, rx, health) = update_channel(8).unwrap();
    let mut bridge = Bridge::new(1, move |x| tx.send(x)).unwrap();
    bridge.route(lease, trades, Method::Trades).unwrap();
    bridge.route(lease, quotes, Method::LastPrice).unwrap();
    for (i, observation) in [
        md::Observation::LastPrice(100),
        md::Observation::Trade {
            price: 101,
            size: 10,
        },
        md::Observation::QuoteImage(md::QuoteImage {
            last: 102,
            indicative: false,
            volume: Some(400),
            interest: None,
            stats: None,
            details: Some(md::QuoteDetails {
                last_size: Some(10),
                ..Default::default()
            }),
            depth: None,
        }),
        md::Observation::LastPrice(102),
    ]
    .into_iter()
    .enumerate()
    {
        let time = Instant::now();
        md_engine
            .apply(
                md::Event {
                    subscription: lease,
                    sequence: Some(i as u64 + 1),
                    trading_date: day(),
                    times: md::Times {
                        exchange: Some(t(0)),
                        provider: None,
                        received_utc: t(0),
                        received: time,
                        normalized: time,
                    },
                    observation,
                },
                &mut bridge,
            )
            .unwrap();
    }
    assert!(!health.lost());
    for item in rx.try_iter() {
        item.apply(&mut a).unwrap();
    }
    let reader = a.reader();
    let tr = reader.latest(trades, FIVE).unwrap().unwrap().1;
    let qr = reader.latest(quotes, FIVE).unwrap().unwrap().1;
    assert_eq!(
        (tr.observations, tr.trade_count, tr.volume.confirmed),
        (1, Some(1), Some(10))
    );
    assert_eq!(
        (qr.observations, qr.trade_count, qr.volume.confirmed),
        (3, None, None)
    );
    let (tx, _rx, health) = update_channel(1).unwrap();
    let update = Update {
        series: trades,
        binding: terms(),
        input: trade(1, 1, 10, 4),
    };
    assert!(tx.send(update));
    assert!(!tx.send(update));
    assert!(health.lost());
    assert!(!tx.send(update));
}

#[test]
fn strict_time_and_historical_provider_revisions_stay_separate() {
    let mut a = Analytics::new(Limits::default()).unwrap();
    let t_series = a.register(config(Method::Trades, vec![ONE])).unwrap();
    let p_series = a
        .register(config(Method::ProviderHistory, vec![ONE]))
        .unwrap();
    let r = a.reader();
    let mut missing = trade(1, 0, 10, 1);
    missing.times.exchange = None;
    assert_eq!(a.apply(t_series, terms(), missing), Err(Error::MissingTime));
    a.apply(t_series, terms(), trade(1, 0, 20, 1)).unwrap();
    a.advance(t(10)).unwrap();
    let mut row = r.latest(t_series, ONE).unwrap().unwrap().1;
    row.prices.high = 95;
    a.historical(p_series, ONE, row).unwrap();
    assert_eq!(a.historical(p_series, ONE, row), Err(Error::Duplicate));
    row.revision += 1;
    row.prices.high = 98;
    a.historical(p_series, ONE, row).unwrap();
    assert_eq!(r.latest(p_series, ONE).unwrap().unwrap().1.prices.high, 98);
    assert_eq!(r.latest(t_series, ONE).unwrap().unwrap().1.prices.high, 20);
}

#[test]
fn par2_capture_replay_produces_the_same_candle_batches() {
    use md::synthetic::{self, Config, Replay, ReplayWriter, Session as Feed, Synthetic};
    let config = Config {
        instruments: 6,
        events: 10_000,
        rate: 2000,
        depth_every: 0,
        duplicate_every: 43,
        hot_share: 0,
        ..Config::default()
    };
    let mut bytes = Vec::new();
    let mut capture = ReplayWriter::new(&mut bytes).unwrap();
    for packet in Synthetic::new(config, day(), Some(t(0))).unwrap() {
        capture.write(&packet).unwrap();
    }
    capture.finish().unwrap();
    let run = || {
        let mut a = Analytics::new(Limits::default()).unwrap();
        let mut feed = Feed::new(6, Instant::now(), md::Policy::default()).unwrap();
        let mut ids = Vec::new();
        let generation = feed.engine.catalog_generation();
        let conn = feed.engine.connection();
        for slot in 0..6 {
            let method = if matches!(synthetic::product(slot), synthetic::Product::Index) {
                Method::Index
            } else {
                Method::Trades
            };
            let cfg = SeriesConfig {
                connection: conn,
                binding: synthetic::binding(slot, generation, 1),
                ..config_for_replay(method)
            };
            ids.push((a.register(cfg).unwrap(), method));
        }
        let mut replay = Replay::new(bytes.as_slice()).unwrap();
        {
            let mut consumer = Bridge::new(6, |u: Update| {
                u.apply(&mut a).unwrap();
                true
            })
            .unwrap();
            for (slot, &(id, method)) in ids.iter().enumerate() {
                consumer
                    .route(feed.subscription(slot).unwrap(), id, method)
                    .unwrap();
            }
            while let Some(packet) = replay.next_record().unwrap() {
                let utc = t(0) + TimeDelta::microseconds(packet.due.as_micros() as i64);
                let frame = md::Frame::new(packet.bytes(), utc, Instant::now()).unwrap();
                if let Err(error) = feed.on_frame(&frame, &mut consumer) {
                    assert_eq!(error, md::Fault::Duplicate);
                }
            }
        }
        assert!(feed.engine.metrics().duplicates > 0);
        a.advance(t(10)).unwrap();
        ids.into_iter()
            .map(|(id, _)| a.reader().latest_n(id, ONE, 20).unwrap().candles)
            .collect::<Vec<_>>()
    };
    let first = run();
    assert!(first.iter().all(|series| !series.is_empty()));
    assert_eq!(first, run());
}

fn config_for_replay(method: Method) -> SeriesConfig {
    SeriesConfig {
        complete_trades: false,
        ..config(method, vec![ONE])
    }
}

#[test]
fn equal_exchange_timestamps_sort_by_connection_epoch_and_valid_prices_drive_freshness() {
    let mut a = Analytics::new(Limits::default()).unwrap();
    let mut cfg = config(Method::LastPrice, vec![FIVE]);
    cfg.connection = uid(100);
    let id = a.register(cfg).unwrap();
    let mut old = quote(1, 2, Some(105), Some(15));
    old.id.connection = uid(100);
    a.apply(id, terms(), old).unwrap();
    a.reconnect(
        id,
        terms(),
        uid(7),
        Gap {
            from: t(2),
            until: t(3),
            kind: GapKind::Disconnected,
        },
    )
    .unwrap();
    a.apply(id, terms(), quote(2, 2, None, Some(60))).unwrap();
    assert!(
        !a.reader()
            .freshness(id, t(2), TimeDelta::seconds(1))
            .unwrap()
    );
    a.apply(id, terms(), quote(3, 2, Some(99), Some(60)))
        .unwrap();
    let (_, candle, stale) = a.reader().latest(id, FIVE).unwrap().unwrap();
    assert_eq!(
        (candle.prices.open, candle.prices.close, stale),
        (105, 99, false)
    );
    a.correct(
        id,
        old.id,
        Some(Input {
            value: Value::Observed {
                price: Some(110),
                cumulative: Some(15),
            },
            ..old
        }),
    )
    .unwrap();
    let (_, candle, _) = a.reader().latest(id, FIVE).unwrap().unwrap();
    assert_eq!((candle.prices.open, candle.prices.close), (110, 99));
    a.stop();
    assert!(a.reader().latest(id, FIVE).unwrap().unwrap().2);
    assert_eq!(
        a.apply(id, terms(), quote(4, 4, Some(70), None)),
        Err(Error::Closed)
    );
}
