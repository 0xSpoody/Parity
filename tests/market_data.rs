use std::{
    sync::{
        Barrier,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::{NaiveDate, TimeZone, Utc};
use parity_db::{
    market_data::{synthetic::*, *},
    runtime::{MarketFilter, Scope},
};
use uuid::Uuid;

fn epoch() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 25, 10, 0, 0).unwrap()
}
fn generation() -> Uuid {
    Uuid::from_u128(72)
}
fn level(price: i64, quantity: i64) -> Level {
    Level { price, quantity }
}
fn caps(mode: SequenceMode) -> Capabilities {
    Capabilities {
        sequences: mode,
        depth: DepthMode::Full { updates: true },
        trades: true,
        snapshot_recovery: true,
    }
}
fn setup(capabilities: Capabilities, policy: Policy) -> (Engine, Subscription) {
    let now = Instant::now();
    let mut feed = Engine::new(
        FeedAuthorization::synthetic(SOURCE).unwrap(),
        generation(),
        1,
        now + Duration::from_secs(60),
        capabilities,
        policy,
        now,
    )
    .unwrap();
    let key = feed
        .subscribe(feed.connection(), binding(0, generation(), 1), now)
        .unwrap();
    (feed, key)
}
fn event(key: Subscription, sequence: Option<u64>, observation: Observation<'_>) -> Event<'_> {
    let now = Instant::now();
    Event {
        subscription: key,
        sequence,
        trading_date: epoch().date_naive(),
        times: Times {
            exchange: None,
            provider: None,
            received_utc: epoch(),
            received: now,
            normalized: now,
        },
        observation,
    }
}
fn apply(
    engine: &mut Engine,
    key: Subscription,
    seq: u64,
    observation: Observation<'_>,
) -> Result<Instant> {
    engine.apply(event(key, Some(seq), observation), &mut NoConsumer)
}

#[test]
fn exact_normalization_checks_range_grid_scales_and_preserves_zero() {
    let p = Precision::new(4, 3, "0.0025".parse().unwrap(), "0.001".parse().unwrap()).unwrap();
    assert_eq!(p.price("123.45750".parse().unwrap()).unwrap(), 1_234_575);
    assert_eq!(p.price("-1.0025".parse().unwrap()).unwrap(), -10025);
    assert_eq!(p.quantity("0".parse().unwrap()).unwrap(), 0);
    assert_eq!(
        p.price("0.0026".parse().unwrap()),
        Err(Fault::InvalidNumber)
    );
    assert_eq!(
        p.quantity("0.0001".parse().unwrap()),
        Err(Fault::InvalidNumber)
    );
    assert_eq!(p.quantity("-1".parse().unwrap()), Err(Fault::InvalidNumber));
    assert_eq!(Decimal::new(i128::MAX, 0).at(18), Err(Fault::InvalidNumber));
    assert_eq!(Decimal::new(1, 19).at(18), Err(Fault::InvalidNumber));
    assert_eq!(
        "9223372036854775807"
            .parse::<Decimal>()
            .unwrap()
            .at(0)
            .unwrap(),
        i64::MAX
    );
    for malformed in [
        "NaN",
        "inf",
        "1e2",
        "1..2",
        " 2",
        "",
        "-",
        "1.0000000000000000001",
    ] {
        assert!(malformed.parse::<Decimal>().is_err(), "{malformed}");
    }
}

#[test]
fn trade_volume_quote_freshness_and_session_state_are_independent() {
    let (mut engine, key) = setup(
        Capabilities {
            depth: DepthMode::None,
            ..caps(SequenceMode::Unsequenced)
        },
        Policy::default(),
    );
    let reader = engine.reader();
    let mut trades = 0;
    let (mut sink, rx, _) = bounded_sink(8, |_: Binding, event: &Event<'_>, _: Instant| {
        u8::from(matches!(event.observation, Observation::Trade { .. }))
    })
    .unwrap();
    for observation in [
        Observation::LastPrice(10100),
        Observation::Trade {
            price: 10200,
            size: 10,
        },
        Observation::CumulativeVolume(600),
        Observation::OpenInterest(0),
        Observation::BestBidAsk {
            bid: Some(level(10195, 2)),
            ask: Some(level(10205, 3)),
        },
    ] {
        engine
            .apply(event(key, None, observation), &mut sink)
            .unwrap();
    }
    while let Ok(x) = rx.try_recv() {
        trades += x;
    }
    assert_eq!(trades, 1);
    let quote = reader.quote(key, Instant::now()).unwrap();
    assert_eq!(
        (quote.last_price, quote.volume, quote.open_interest),
        (Some(10200), Some(600), Some(0))
    );
    assert!(quote.last_price_fresh && quote.best_fresh);
    assert!(reader.book(key, Instant::now()).is_none());
    let volume = event(key, None, Observation::CumulativeVolume(590));
    assert_eq!(
        engine.apply(volume, &mut NoConsumer),
        Err(Fault::InvalidNumber)
    );
    let mut older = event(key, None, Observation::LastPrice(10000));
    older.times.exchange = Some(epoch() - chrono::Duration::seconds(1));
    assert_eq!(engine.apply(older, &mut NoConsumer), Err(Fault::OutOfOrder));
    assert_eq!(
        reader
            .quote(key, Instant::now() + Duration::from_secs(6))
            .unwrap()
            .freshness,
        Freshness::Stale
    );
    engine
        .apply(
            event(key, None, Observation::Session { number: 2 }),
            &mut NoConsumer,
        )
        .unwrap();
    assert_eq!(reader.quote(key, Instant::now()).unwrap().volume, None);
    assert_eq!(reader.quote(key, Instant::now()).unwrap().session, Some(2));
    let mut tomorrow = event(key, None, Observation::CumulativeVolume(1));
    tomorrow.trading_date = tomorrow.trading_date.succ_opt().unwrap();
    engine.apply(tomorrow, &mut NoConsumer).unwrap();
    assert_eq!(reader.quote(key, Instant::now()).unwrap().volume, Some(1));
    assert_eq!(reader.quote(key, Instant::now()).unwrap().session, None);
}

#[test]
fn incremental_book_rejects_corruption_and_recovers_with_an_authoritative_snapshot() {
    let (mut engine, key) = setup(caps(SequenceMode::Stream), Policy::default());
    let reader = engine.reader();
    let bids = [level(100, 5), level(95, 10)];
    let asks = [level(105, 1), level(110, 2)];
    let snapshot = Observation::DepthSnapshot {
        kind: DepthKind::Full,
        bids: &bids,
        asks: &asks,
    };
    apply(&mut engine, key, 1, snapshot).unwrap();
    let changes = [
        Change {
            side: Side::Bid,
            level: level(100, 0),
        },
        Change {
            side: Side::Bid,
            level: level(90, 1),
        },
    ];
    apply(&mut engine, key, 2, Observation::DepthUpdate(&changes)).unwrap();
    assert_eq!(
        reader.book(key, Instant::now()).unwrap().bids,
        [level(95, 10), level(90, 1)]
    );
    assert_eq!(
        apply(&mut engine, key, 2, Observation::DepthUpdate(&changes)),
        Err(Fault::Duplicate)
    );
    assert_eq!(apply(&mut engine, key, 1, snapshot), Err(Fault::OutOfOrder));
    assert_eq!(
        apply(&mut engine, key, 4, Observation::DepthUpdate(&changes)),
        Err(Fault::RecoveryRequired)
    );
    assert!(engine.recovery_needed(key));
    assert!(reader.book(key, Instant::now()).is_none());
    assert_eq!(
        apply(&mut engine, key, 5, Observation::DepthUpdate(&changes)),
        Err(Fault::RecoveryRequired)
    );
    apply(&mut engine, key, 6, snapshot).unwrap();
    assert_eq!(reader.book(key, Instant::now()).unwrap().bids, bids);
    assert_eq!(engine.metrics().recoveries, 1);
    assert!(engine.health().continuity_lost);
    let crossing = [Change {
        side: Side::Bid,
        level: level(110, 100),
    }];
    assert_eq!(
        apply(&mut engine, key, 7, Observation::DepthUpdate(&crossing)),
        Err(Fault::InvalidBook)
    );
    assert!(reader.book(key, Instant::now()).is_none());
    apply(&mut engine, key, 8, snapshot).unwrap();
    let repeated = [Change {
        side: Side::Bid,
        level: level(100, 1),
    }; 2];
    assert_eq!(
        apply(&mut engine, key, 9, Observation::DepthUpdate(&repeated)),
        Err(Fault::InvalidBook)
    );
    assert_eq!(engine.metrics().sequence_gaps, 1);
    let (mut fixed, key) = setup(
        Capabilities {
            depth: DepthMode::Fixed(1),
            ..caps(SequenceMode::Subscription)
        },
        Policy::default(),
    );
    apply(
        &mut fixed,
        key,
        1,
        Observation::DepthSnapshot {
            kind: DepthKind::Top(1),
            bids: &bids[..1],
            asks: &asks[..1],
        },
    )
    .unwrap();
    assert_eq!(
        apply(&mut fixed, key, 2, Observation::DepthUpdate(&changes)),
        Err(Fault::Unsupported)
    );
}

#[test]
fn stream_gaps_and_subscription_gaps_have_distinct_scope() {
    let run = |mode| {
        let (mut engine, a) = setup(caps(mode), Policy::default());
        let b = engine
            .subscribe(
                engine.connection(),
                binding(1, generation(), 1),
                Instant::now(),
            )
            .unwrap();
        apply(&mut engine, a, 1, Observation::LastPrice(100)).unwrap();
        let first_b = if mode == SequenceMode::Stream { 2 } else { 1 };
        apply(&mut engine, b, first_b, Observation::LastPrice(200)).unwrap();
        assert_eq!(
            apply(&mut engine, a, 5, Observation::LastPrice(100)),
            Err(Fault::RecoveryRequired)
        );
        engine.reader().quote(b, Instant::now()).unwrap().freshness
    };
    assert_eq!(run(SequenceMode::Stream), Freshness::RecoveryRequired);
    assert_eq!(run(SequenceMode::Subscription), Freshness::Current);
}

#[test]
fn bounded_overload_cancels_continuity_and_reconnect_restores_subscriptions() {
    let (mut engine, key) = setup(
        caps(SequenceMode::Stream),
        Policy {
            subscriptions: 1,
            ..Policy::default()
        },
    );
    let reader = engine.reader();
    let old = engine.connection();
    apply(&mut engine, key, 1, Observation::LastPrice(100)).unwrap();
    let (sender, receiver) = bounded_ingress(&engine, 2).unwrap();
    sender.try_push(1).unwrap();
    sender.try_push(2).unwrap();
    assert_eq!(sender.try_push(3), Err(Fault::Overload));
    assert_eq!(
        reader.quote(key, Instant::now()).unwrap().freshness,
        Freshness::Stale
    );
    sender.close();
    assert_eq!(receiver.receive(Duration::ZERO), Err(Fault::Closed));
    let report = receiver.report();
    assert_eq!(
        (
            report.high_water,
            report.rejected,
            report.discarded,
            report.coalesced
        ),
        (2, 1, 2, 0)
    );
    assert_eq!(
        apply(&mut engine, key, 2, Observation::LastPrice(105)),
        Err(Fault::Overload)
    );
    let (old_input, _old_output) = bounded_ingress(&engine, 1).unwrap();
    let new = engine.reconnect(Instant::now()).unwrap();
    assert_ne!(old, new);
    old_input.try_push(1).unwrap();
    assert_eq!(old_input.try_push(2), Err(Fault::Overload));
    assert_eq!(engine.health().status, ConnectionStatus::Connected);
    assert!(reader.quote(key, Instant::now()).is_none());
    let fresh = engine
        .subscribe(new, binding(0, generation(), 1), Instant::now())
        .unwrap();
    assert_eq!(
        engine.subscribe(new, binding(1, generation(), 1), Instant::now()),
        Err(Fault::Limit)
    );
    assert_eq!(
        apply(&mut engine, key, 3, Observation::LastPrice(110)),
        Err(Fault::StaleConnection)
    );
    let (mut sink, _consumer, loss) =
        bounded_sink(1, |_: Binding, _: &Event<'_>, _: Instant| 1).unwrap();
    engine
        .apply(
            event(fresh, Some(1), Observation::LastPrice(110)),
            &mut sink,
        )
        .unwrap();
    engine
        .apply(
            event(fresh, Some(2), Observation::LastPrice(115)),
            &mut sink,
        )
        .unwrap();
    assert!(loss.continuity_lost());
    assert_eq!(engine.metrics().downstream_loss, 1);
    assert!(engine.poll_timeout(Instant::now() + Duration::from_secs(12)));
    assert_eq!(engine.metrics().heartbeat_timeouts, 1);
    let current = engine.reconnect(Instant::now()).unwrap();
    let other = engine
        .subscribe(current, binding(0, generation(), 1), Instant::now())
        .unwrap();
    engine.unsubscribe(other).unwrap();
    let repeated = engine
        .subscribe(current, binding(0, generation(), 1), Instant::now())
        .unwrap();
    assert_ne!(other, repeated);
    assert_eq!(
        apply(&mut engine, other, 1, Observation::LastPrice(100)),
        Err(Fault::StaleSubscription)
    );
    engine.stop();
    assert_eq!(engine.reconnect(Instant::now()), Err(Fault::Closed));
}

#[test]
fn source_isolation_catalog_epoch_and_concurrent_quote_reads() {
    let now = Instant::now();
    let (mut feed, key) = setup(caps(SequenceMode::Stream), Policy::default());
    let mut other = binding(0, generation(), 1);
    other.source.provider = Uuid::from_u128(99);
    assert_eq!(
        feed.subscribe(feed.connection(), other, now),
        Err(Fault::AccessDenied)
    );
    let mut separate = Engine::new(
        FeedAuthorization::synthetic(other.source).unwrap(),
        generation(),
        1,
        now + Duration::from_secs(60),
        caps(SequenceMode::Stream),
        Policy::default(),
        now,
    )
    .unwrap();
    let id = separate
        .subscribe(separate.connection(), other, now)
        .unwrap();
    apply(&mut separate, id, 1, Observation::LastPrice(500)).unwrap();
    let reader = feed.reader();
    let barrier = Barrier::new(2);
    let stop = AtomicBool::new(false);
    std::thread::scope(|threads| {
        let check = threads.spawn(|| {
            barrier.wait();
            let mut read = 0;
            loop {
                let q = reader.quote(key, Instant::now()).unwrap();
                if let Some((b, a)) = q.bid.zip(q.ask) {
                    assert_eq!(b.price + 10, a.price);
                    read += 1;
                }
                if stop.load(Ordering::Acquire) {
                    return read;
                }
            }
        });
        barrier.wait();
        for seq in 1..=20_000 {
            let value = (seq % 100) as i64 * 5;
            apply(
                &mut feed,
                key,
                seq,
                Observation::BestBidAsk {
                    bid: Some(level(value, 1)),
                    ask: Some(level(value + 10, 2)),
                },
            )
            .unwrap();
        }
        stop.store(true, Ordering::Release);
        assert!(check.join().unwrap() > 0);
    });
    assert_eq!(
        separate
            .reader()
            .quote(id, Instant::now())
            .unwrap()
            .last_price,
        Some(500)
    );
    assert_eq!(
        feed.verify_catalog(Uuid::from_u128(908)),
        Err(Fault::StaleCatalog)
    );
    assert_eq!(feed.reconnect(Instant::now()), Err(Fault::StaleCatalog));
    assert_eq!(feed.verify_catalog(generation()), Err(Fault::StaleCatalog));
    assert_eq!(
        reader.quote(key, Instant::now()).unwrap().freshness,
        Freshness::Stale
    );
    let orphan = separate.reader();
    drop(separate);
    assert_eq!(orphan.health().status, ConnectionStatus::Stopped);
    assert_eq!(
        orphan.quote(id, Instant::now()).unwrap().freshness,
        Freshness::Stale
    );
}

#[test]
fn fixture_replay_is_deterministic_and_malformed_inputs_are_bounded() {
    let config = Config {
        instruments: 16,
        events: 1000,
        depth_every: 8,
        duplicate_every: 19,
        reorder_every: 23,
        ..Config::default()
    };
    let date = NaiveDate::from_ymd_opt(2026, 11, 25).unwrap();
    let mut enc = ReplayWriter::new(Vec::new()).unwrap();
    let mut data = Vec::new();
    let mut writer = ReplayWriter::new(&mut data).unwrap();
    for frame in Synthetic::new(config, date, None).unwrap() {
        enc.write(&frame).unwrap();
        writer.write(&frame).unwrap();
    }
    writer.finish().unwrap();
    let mut replay = Replay::new(data.as_slice()).unwrap();
    let mut session = Session::new(16, Instant::now(), Policy::default()).unwrap();
    let mut repeat = Session::new(16, Instant::now(), Policy::default()).unwrap();
    for original in Synthetic::new(config, date, None).unwrap() {
        let captured = replay.next_record().unwrap().unwrap();
        assert_eq!(original.due, captured.due);
        assert_eq!(original.bytes(), captured.bytes());
        let a = Frame::new(original.bytes(), epoch(), Instant::now()).unwrap();
        let b = Frame::new(captured.bytes(), epoch(), Instant::now()).unwrap();
        assert_eq!(
            session.on_frame(&a, &mut NoConsumer).is_ok(),
            repeat.on_frame(&b, &mut NoConsumer).is_ok()
        );
    }
    assert!(replay.next_record().unwrap().is_none());
    assert!(session.engine.metrics().duplicates > 0 && session.engine.metrics().out_of_order > 0);
    assert_eq!(
        session.engine.metrics().applied,
        repeat.engine.metrics().applied
    );
    assert_eq!(
        session.engine.metrics().recoveries,
        repeat.engine.metrics().recoveries
    );
    let mut cut = Replay::new(&data[..data.len() - 1]).unwrap();
    for _ in 0..999 {
        cut.next_record().unwrap();
    }
    assert!(matches!(cut.next_record(), Err(Fault::Malformed)));
    assert!(matches!(
        WireDecoder.decode(&[0; FRAME_BYTES + 1]),
        Err(Fault::Limit)
    ));
    assert!(matches!(
        WireDecoder.decode(&[0; 31]),
        Err(Fault::Malformed)
    ));
    let first = Frame::<{ MAX_FRAME + 1 }>::new(&[1], epoch(), Instant::now());
    assert!(matches!(first, Err(Fault::Limit)));
    let bad = Frame::new(&[0; 31], epoch(), Instant::now()).unwrap();
    assert!(session.on_frame(&bad, &mut NoConsumer).is_err());
    assert_eq!(session.diagnostics.decode_errors, 1);
    assert_eq!(
        session.engine.health().status,
        ConnectionStatus::Disconnected
    );
    let mut local =
        LocalTransport::new(Synthetic::new(config, date, None).unwrap(), 16, config.rate).unwrap();
    let other = FeedAuthorization::synthetic(Source {
        provider: Uuid::from_u128(99),
        ..SOURCE
    })
    .unwrap();
    assert_eq!(local.connect(other, generation()), Err(Fault::AccessDenied));
    local
        .connect(FeedAuthorization::synthetic(SOURCE).unwrap(), generation())
        .unwrap();
    let register = SubscribeRequest {
        token: "fixture-0",
        series: None,
        scope: Scope::Global,
        market: MarketFilter::default(),
    };
    let ack = local.subscribe(register).unwrap();
    assert!(matches!(local.subscribe(register), Err(Fault::Ambiguous)));
    assert!(matches!(
        local.receive(
            &mut [0; FRAME_BYTES],
            Instant::now() + Duration::from_secs(1)
        ),
        Ok(TransportEvent::Frame(_))
    ));
    local.unsubscribe(ack).unwrap();
    local.close();
    assert!(matches!(
        local.receive(&mut [0; FRAME_BYTES], Instant::now()),
        Err(Fault::Closed)
    ));
    let mut pause =
        Reconnect::new(Duration::from_millis(10), Duration::from_millis(80), 42).unwrap();
    let delays = (0..10).map(|_| pause.next_delay()).collect::<Vec<_>>();
    assert!(delays.windows(2).take(3).all(|d| d[0] <= d[1]));
    assert!(delays.iter().all(|d| *d <= Duration::from_millis(80)));
}

#[test]
fn synthetic_products_normalize_on_distinct_grids_without_index_trades() {
    struct Products([usize; Product::ALL.len()]);
    impl Consumer for Products {
        fn consume(&mut self, binding: Binding, event: &Event<'_>, _: Instant) -> bool {
            let slot = binding.instrument.as_u128() as usize - 1;
            self.0[slot] += 1;
            if matches!(product(slot), Product::Index) {
                assert!(binding.listing.is_none());
                assert!(matches!(event.observation, Observation::LastPrice(_)));
            } else {
                assert!(binding.listing.is_some());
            }
            true
        }
    }

    let now = Instant::now();
    let mut feed = Session::new(Product::ALL.len(), now, Policy::default()).unwrap();
    let config = Config {
        instruments: Product::ALL.len(),
        events: 4096,
        hot_share: 0,
        ..Config::default()
    };
    let mut products = Products([0; Product::ALL.len()]);
    for record in Synthetic::new(config, epoch().date_naive(), None).unwrap() {
        let frame = Frame::new(record.bytes(), epoch(), Instant::now()).unwrap();
        feed.on_frame(&frame, &mut products).unwrap();
    }
    assert!(products.0.into_iter().all(|n| n > 0));
    let mut grids = (0..Product::ALL.len())
        .map(|slot| {
            let precision = binding(slot, generation(), 1).precision;
            (
                precision.price_scale,
                precision.quantity_scale,
                precision.tick,
                precision.step,
            )
        })
        .collect::<Vec<_>>();
    grids.sort_unstable();
    grids.dedup();
    assert_eq!(grids.len(), 6);
}

#[test]
fn deterministic_depth_updates_match_a_sorted_price_map() {
    use std::collections::BTreeMap;

    let (mut engine, key) = setup(caps(SequenceMode::Stream), Policy::default());
    let reader = engine.reader();
    apply(
        &mut engine,
        key,
        1,
        Observation::DepthSnapshot {
            kind: DepthKind::Full,
            bids: &[],
            asks: &[level(105, 2)],
        },
    )
    .unwrap();
    let mut state = 1u64;
    let mut expected = BTreeMap::new();
    for seq in 2..=512 {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        let price = 100 - (state >> 33) as i64 % 16 * 5;
        let quantity = (state >> 44) as i64 % 7;
        if quantity == 0 && expected.remove(&price).is_none() {
            continue;
        }
        if quantity != 0 {
            expected.insert(price, quantity);
        }
        let next = engine.metrics().applied + 1;
        apply(
            &mut engine,
            key,
            next,
            Observation::DepthUpdate(&[Change {
                side: Side::Bid,
                level: level(price, quantity),
            }]),
        )
        .unwrap();
        let actual = reader.book(key, Instant::now()).unwrap();
        assert!(
            actual
                .bids
                .iter()
                .copied()
                .eq(expected.iter().rev().map(|(&p, &q)| level(p, q))),
            "draw {seq}"
        );
        assert_eq!(actual.asks, [level(105, 2)]);
    }
}

#[test]
fn explicit_reset_missing_sequence_and_future_times_are_observable() {
    let (mut engine, key) = setup(caps(SequenceMode::Stream), Policy::default());
    let reader = engine.reader();
    assert_eq!(
        apply(&mut engine, key, 98, Observation::DepthUpdate(&[])),
        Err(Fault::RecoveryRequired)
    );
    assert!(engine.recovery_needed(key));
    let book = Observation::DepthSnapshot {
        kind: DepthKind::Full,
        bids: &[level(95, 1)],
        asks: &[level(105, 1)],
    };
    apply(&mut engine, key, 99, book).unwrap();
    let mut future = event(key, Some(100), Observation::LastPrice(100));
    future.times.exchange = Some(epoch() + chrono::Duration::seconds(10));
    assert_eq!(
        engine.apply(future, &mut NoConsumer),
        Err(Fault::InvalidTimestamp)
    );
    assert!(reader.book(key, Instant::now()).is_none());
    apply(&mut engine, key, 101, book).unwrap();
    assert!(reader.book(key, Instant::now()).is_some());

    let previous = engine.connection();
    engine
        .control(
            previous,
            FeedControl::MarketStatus(TradingStatus::Halted),
            Instant::now(),
        )
        .unwrap();
    assert_eq!(reader.health().market, Some(TradingStatus::Halted));
    engine
        .control(previous, FeedControl::Reset, Instant::now())
        .unwrap();
    assert_eq!(reader.health().status, ConnectionStatus::Recovering);
    assert_eq!(
        reader.quote(key, Instant::now()).unwrap().freshness,
        Freshness::Stale
    );
    let now = Instant::now();
    let current = engine.reconnect(now).unwrap();
    let new_key = engine
        .subscribe(current, binding(0, generation(), 1), now)
        .unwrap();
    assert_eq!(
        engine.apply(
            event(new_key, None, Observation::LastPrice(100)),
            &mut NoConsumer
        ),
        Err(Fault::InvalidSequence)
    );
    assert_eq!(reader.health().status, ConnectionStatus::Disconnected);

    let mut session = Session::new(1, now, Policy::default()).unwrap();
    let bad = Frame::new(&[0; 31], epoch(), Instant::now()).unwrap();
    assert_eq!(
        session
            .on_frame_from(previous, &bad, &mut NoConsumer)
            .unwrap_err(),
        Fault::StaleConnection
    );
    assert_eq!(session.diagnostics.decode_errors, 0);
}
