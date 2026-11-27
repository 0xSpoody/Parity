use std::{hint::black_box, time::Instant};

use chrono::{DateTime, TimeDelta, Utc};
use parity_db::{
    execution::Account,
    history::ObservationId,
    market_data::{Decimal, Source},
    portfolio::{
        Accounting, Action, Asset, CashKind, Event, Fact, Fault, FxMark, Mark, MarkKind, Policy,
        PositionKey, Provenance, Scope, Terms,
        live::{Coverage, LivePortfolios},
    },
};
use uuid::Uuid;

#[path = "../src/gateway_cli/allocations.rs"]
mod allocations;

const GEN: Uuid = Uuid::from_u128(70);
const CURRENCY: Uuid = Uuid::from_u128(90);
const FOREIGN: Uuid = Uuid::from_u128(91);
const SOURCE: Source = Source {
    provider: Uuid::from_u128(71),
    dataset: Uuid::from_u128(72),
    stream: 1,
};

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}
fn time(n: i64) -> DateTime<Utc> {
    DateTime::UNIX_EPOCH + TimeDelta::seconds(n)
}
fn d(n: i128) -> Decimal {
    Decimal::new(n, 2)
}
fn scope(n: u128) -> Scope {
    Scope {
        portfolio: id(n),
        account: Account {
            tenant: id(53),
            id: id(n),
        },
    }
}
fn key(n: u128) -> PositionKey {
    PositionKey {
        instrument: id(n),
        listing: Some(id(n + 20_000)),
        book: 1,
    }
}

fn apply(book: &mut Accounting, identity: u128, fact: Fact) {
    book.apply(&Event {
        id: id(identity),
        version: 1,
        effective_at: time(1),
        ordinal: 0,
        trade_date: None,
        settlement_date: None,
        provenance: Provenance {
            source: SOURCE.provider,
            external_id: identity.to_string(),
            evidence: "synthetic fixture".into(),
            observed_at: time(1),
        },
        action: Action::Apply { fact },
    })
    .unwrap();
}

fn invest(book: &mut Accounting, key: PositionKey, currency: Uuid, units: i128, class: Asset) {
    apply(
        book,
        key.instrument.as_u128(),
        Fact::Trade {
            key,
            terms: Terms {
                asset: class,
                specification: id(81),
                currency,
                money_scale: 2,
                quantity_scale: 2,
                multiplier: Decimal::new(1, 0),
            },
            quantity: d(units),
            price: d(1000),
            charges: Some(d(0)),
        },
    );
}

fn mark(key: PositionKey, currency: Uuid, n: i64, price: i128, kind: MarkKind) -> Mark {
    Mark {
        instrument: key.instrument,
        listing: key.listing,
        specification: id(81),
        currency,
        source: SOURCE,
        observation: ObservationId::Capture {
            epoch: GEN,
            ordinal: n as u64,
        },
        revision: 0,
        effective_at: time(n),
        recorded_at: time(n),
        fresh_until: time(n + 300),
        kind,
        price: d(price),
    }
}

#[test]
fn exact_incremental_updates_match_independent_signed_oracle() {
    let k = key(1);
    let unrelated = key(2);
    let mut books = LivePortfolios::new(GEN, SOURCE).unwrap();
    for (n, key, currency, units) in [
        (1, k, FOREIGN, 150),
        (2, k, FOREIGN, -300),
        (3, unrelated, CURRENCY, 700),
    ] {
        let mut book = Accounting::new(Policy::FifoV1);
        invest(&mut book, key, currency, units, Asset::Equity);
        apply(
            &mut book,
            100,
            Fact::Cash {
                currency,
                scale: 2,
                amount: d(10000),
                category: CashKind::Deposit,
                movement: None,
            },
        );
        books.install(scope(n), 2, CURRENCY, 2, &book).unwrap();
    }
    assert_eq!(
        books.summary(scope(1), time(2)).unwrap().coverage,
        Coverage::Missing
    );
    let mut seed = 555_u64;
    for n in 2..=500 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let price = 900 + i128::from((seed >> 32) % 100) * 4;
        let rate = if n % 2 == 0 { 200 } else { 100 };
        let price_observation = mark(k, FOREIGN, n, price, MarkKind::Trade);
        assert_eq!(
            books.update_price(GEN, price_observation, time(n)).unwrap(),
            2
        );
        let fx = FxMark {
            from: FOREIGN,
            to: CURRENCY,
            source: SOURCE,
            observation: price_observation.observation,
            revision: 0,
            effective_at: time(n),
            recorded_at: time(n),
            fresh_until: time(n + 300),
            rate: d(rate),
        };
        assert_eq!(books.update_fx(GEN, fx, time(n)).unwrap(), 2);
        for (id, unit) in [(1, 150), (2, -300)] {
            let expected_market = price * unit / 100 * rate / 100;
            let expected_cash = (10_000 - 1000 * unit / 100) * rate / 100;
            let summary = books.summary(scope(id), time(n)).unwrap();
            assert_eq!(summary.coverage, Coverage::Complete);
            let totals = summary.amounts.unwrap();
            assert_eq!(
                totals.economic,
                expected_cash + expected_market,
                "seed 555 step {n}"
            );
            assert_eq!(
                (totals.long, totals.short),
                (expected_market.max(0), -expected_market.min(0))
            );
        }
        assert_eq!(books.summary(scope(3), time(n)).unwrap().market, 3);
        assert_eq!(
            books.update_price(GEN, price_observation, time(n)).unwrap(),
            0
        );
    }
    let old = books.summary(scope(1), time(800)).unwrap();
    assert_eq!(old.coverage, Coverage::Complete);
    assert_eq!(
        books.summary(scope(1), time(801)).unwrap().coverage,
        Coverage::Stale
    );
    let corrected = Mark {
        revision: 1,
        recorded_at: time(501),
        price: d(1000),
        ..mark(k, FOREIGN, 500, 980, MarkKind::Trade)
    };
    assert_eq!(books.update_price(GEN, corrected, time(501)).unwrap(), 2);
    books.remove(id(2));
    assert!(matches!(
        books.summary(scope(2), time(501)),
        Err(Fault::Scope)
    ));
    assert_eq!(
        books
            .update_price(GEN, mark(k, FOREIGN, 502, 1020, MarkKind::Trade), time(502))
            .unwrap(),
        1
    );
    books.reset(id(83), SOURCE).unwrap();
    assert_eq!(
        books.update_price(GEN, corrected, time(501)),
        Err(Fault::Scope)
    );
    assert!(matches!(
        books.summary(scope(1), time(501)),
        Err(Fault::Scope)
    ));
}

#[test]
fn derivative_settlement_and_fund_marks_stay_distinct() {
    let mut state = Accounting::new(Policy::WeightedAverageV1);
    let fund = key(1);
    let future = key(2);
    let option = key(3);
    invest(&mut state, fund, CURRENCY, 125, Asset::FundNav);
    invest(&mut state, future, CURRENCY, -300, Asset::Future);
    invest(&mut state, option, CURRENCY, 200, Asset::Option);
    let mut live = LivePortfolios::new(GEN, SOURCE).unwrap();
    live.install(scope(1), 3, CURRENCY, 2, &state).unwrap();
    live.update_price(GEN, mark(fund, CURRENCY, 2, 1120, MarkKind::Nav), time(2))
        .unwrap();
    live.update_price(
        GEN,
        mark(future, CURRENCY, 2, 1100, MarkKind::Settlement),
        time(2),
    )
    .unwrap();
    live.update_price(
        GEN,
        mark(option, CURRENCY, 2, 1200, MarkKind::Premium),
        time(2),
    )
    .unwrap();
    let before = live.summary(scope(1), time(2)).unwrap();
    assert_eq!(before.unpriced_exposure, 1);
    let sums = before.amounts.unwrap();
    assert_eq!(
        (
            sums.economic,
            sums.cash,
            sums.long,
            sums.short,
            sums.notional
        ),
        (250, -3250, 1400, 3300, -3300)
    );
    let terms = state.positions[&future].terms;
    apply(
        &mut state,
        9,
        Fact::Variation {
            key: future,
            terms,
            settlement_price: d(1100),
            observed_cash: d(-300),
        },
    );
    assert!(live.install(scope(1), 4, CURRENCY, 2, &state).unwrap());
    assert!(!live.install(scope(1), 4, CURRENCY, 2, &state).unwrap());
    let after = live.summary(scope(1), time(2)).unwrap().amounts.unwrap();
    assert_eq!(after.economic, sums.economic);
    assert_eq!(after.cash, -3550);
    assert_eq!(after.realized_gross, -300);
}

fn counter(label: &str) {
    if cfg!(windows) {
        let query = format!(
            "Get-Process -Id {} | Select-Object CPU,WorkingSet64,PeakWorkingSet64 | ConvertTo-Json -Compress",
            std::process::id()
        );
        if let Ok(result) = std::process::Command::new("powershell")
            .args(["-NoProfile", "-Command", &query])
            .output()
        {
            println!(
                "PORTFOLIO_LIVE_PROCESS {label} {}",
                String::from_utf8_lossy(&result.stdout).trim()
            );
        }
    }
}

fn measure(label: &str, size: usize, n: usize, mut operation: impl FnMut(usize) -> usize) {
    let mut times = Vec::with_capacity(n);
    let mut edges = 0;
    let baseline = allocations::Counts::read();
    let start = Instant::now();
    for i in 0..n {
        let began = Instant::now();
        edges += black_box(operation(i));
        times.push(began.elapsed().as_nanos());
    }
    let wall = start.elapsed().as_secs_f64();
    let counts = allocations::Counts::read();
    times.sort_unstable();
    let p = |percent: usize| times[(n * percent).div_ceil(1000) - 1];
    println!(
        "PORTFOLIO_LIVE {label} size={size} n={n} input_per_s={:.0} dependent_per_s={:.0} p50_ns={} p95_ns={} p99_ns={} p999_ns={} max_ns={}",
        n as f64 / wall,
        edges as f64 / wall,
        p(500),
        p(950),
        p(990),
        p(999),
        times[n - 1]
    );
    println!(
        "PORTFOLIO_LIVE_ALLOC {label} size={size} {}",
        counts.since(&baseline, wall)
    );
}

#[test]
#[ignore = "bounded scheduled release trace"]
fn scheduled_shared_mix() {
    const POPULATION: usize = 1000;
    const OFFERED: usize = 200;
    const SAMPLES: usize = 1600;
    let mut live = LivePortfolios::new(GEN, SOURCE).unwrap();
    let hot = key(1);
    for n in 1..=POPULATION {
        let mut state = Accounting::new(Policy::FifoV1);
        invest(&mut state, hot, FOREIGN, 100, Asset::Equity);
        invest(
            &mut state,
            key(n as u128 + 10),
            CURRENCY,
            100,
            Asset::Equity,
        );
        live.install(scope(n as u128), 2, CURRENCY, 2, &state)
            .unwrap();
    }
    for (burst, samples) in [(false, SAMPLES), (true, 100)] {
        let mut queue = Vec::with_capacity(samples);
        let mut calculation = Vec::with_capacity(samples);
        let mut complete = Vec::with_capacity(samples);
        let mut touched = 0;
        let start = Instant::now();
        for i in 0..samples {
            let due = if burst {
                start
            } else {
                start + std::time::Duration::from_micros((i * 1_000_000 / OFFERED) as u64)
            };
            if let Some(wait) = due.checked_duration_since(Instant::now()) {
                std::thread::sleep(wait);
            }
            let begun = Instant::now();
            let tick = if burst { 10_000 } else { 10 } + i as i64;
            let market = 900 + i as i128 % 50;
            touched += match i % 10 {
                0 => live
                    .update_fx(
                        GEN,
                        FxMark {
                            from: FOREIGN,
                            to: CURRENCY,
                            source: SOURCE,
                            observation: ObservationId::Capture {
                                epoch: GEN,
                                ordinal: tick as u64,
                            },
                            revision: 0,
                            effective_at: time(tick),
                            recorded_at: time(tick),
                            fresh_until: time(tick + 300),
                            rate: d(120),
                        },
                        time(tick),
                    )
                    .unwrap(),
                1..=3 => live
                    .update_price(
                        GEN,
                        mark(hot, FOREIGN, tick, market, MarkKind::Trade),
                        time(tick),
                    )
                    .unwrap(),
                4..=8 => live
                    .update_price(
                        GEN,
                        mark(
                            key((i % POPULATION + 11) as u128),
                            CURRENCY,
                            tick,
                            market,
                            MarkKind::Trade,
                        ),
                        time(tick),
                    )
                    .unwrap(),
                _ => live
                    .update_price(
                        GEN,
                        mark(key(15_000), CURRENCY, tick, market, MarkKind::Trade),
                        time(tick),
                    )
                    .unwrap(),
            };
            let done = Instant::now();
            queue.push(begun.duration_since(due).as_nanos());
            calculation.push(done.duration_since(begun).as_nanos());
            complete.push(done.duration_since(due).as_nanos());
        }
        let wall = start.elapsed().as_secs_f64();
        println!(
            "PORTFOLIO_LIVE_MIX burst={burst} offered_per_s={} input={} achieved_per_s={:.1} position_or_book_edges={} edge_rate={:.1}",
            if burst { 0 } else { OFFERED },
            samples,
            samples as f64 / wall,
            touched,
            touched as f64 / wall
        );
        for (label, mut values) in [
            ("schedule", queue),
            ("compute", calculation),
            ("scheduled_end_to_end", complete),
        ] {
            values.sort_unstable();
            let p = |rank: usize| values[(samples * rank).div_ceil(1000) - 1];
            println!(
                "PORTFOLIO_LIVE_MIX_STAGE {label} burst={burst} p50_ns={} p95_ns={} p99_ns={} p999_ns={} max_ns={}",
                p(500),
                p(950),
                p(990),
                p(999),
                values[samples - 1]
            );
        }
    }
}

#[test]
#[ignore = "release-only dependency matrix"]
fn dependency_matrix() {
    for size in [100, 1_000, 10_000] {
        let mut live = LivePortfolios::new(GEN, SOURCE).unwrap();
        let mut book = Accounting::new(Policy::FifoV1);
        for index in 1..=size {
            invest(&mut book, key(index as u128), CURRENCY, 100, Asset::Equity);
        }
        let built = Instant::now();
        live.install(scope(1), 1, CURRENCY, 2, &book).unwrap();
        println!(
            "PORTFOLIO_LIVE_BOOT positions={size} portfolios=1 us={}",
            built.elapsed().as_micros()
        );
        measure("one_dependent", size, 10_000, |i| {
            let n = i as i64 + 2;
            live.update_price(
                GEN,
                mark(key(1), CURRENCY, n, 1000 + n as i128 % 10, MarkKind::Trade),
                time(n),
            )
            .unwrap()
        });
        measure("unrelated", size, 10_000, |i| {
            let n = i as i64 + 2;
            live.update_price(
                GEN,
                mark(key(15_000), CURRENCY, n, 1000, MarkKind::Trade),
                time(n),
            )
            .unwrap()
        });
    }
    for size in [1000, 10_000, 100_000] {
        let mut live = LivePortfolios::new(GEN, SOURCE).unwrap();
        let mut book = Accounting::new(Policy::FifoV1);
        invest(&mut book, key(1), FOREIGN, 100, Asset::Equity);
        let start = Instant::now();
        for n in 1..=size {
            live.install(scope(n as u128), 1, CURRENCY, 2, &book)
                .unwrap();
        }
        println!(
            "PORTFOLIO_LIVE_BOOT positions={size} portfolios={size} us={}",
            start.elapsed().as_micros()
        );
        counter(&format!("shared_{size}"));
        let mut rounds = 0;
        measure("shared_price", size, 100, |i| {
            let n = i as i64 + 2;
            rounds += 1;
            live.update_price(
                GEN,
                mark(key(1), FOREIGN, n, 1000 + n as i128 % 10, MarkKind::Trade),
                time(n),
            )
            .unwrap()
        });
        measure("shared_fx", size, 100, |i| {
            let n = i as i64 + 2;
            live.update_fx(
                GEN,
                FxMark {
                    from: FOREIGN,
                    to: CURRENCY,
                    source: SOURCE,
                    observation: ObservationId::Capture {
                        epoch: GEN,
                        ordinal: n as u64,
                    },
                    revision: 0,
                    effective_at: time(n),
                    recorded_at: time(n),
                    fresh_until: time(n + 300),
                    rate: d(125),
                },
                time(n),
            )
            .unwrap()
        });
        assert_eq!(rounds, 100);
        assert_eq!(
            live.summary(scope(size as u128), time(102))
                .unwrap()
                .coverage,
            Coverage::Complete
        );
        counter(&format!("shared_{size}_after"));
    }
}
