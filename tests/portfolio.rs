mod portfolio_db;
mod portfolio_perf;

use chrono::{DateTime, Utc};
use parity_db::{
    history::ObservationId,
    market_data::{Decimal, Source},
    portfolio::*,
};
use uuid::Uuid;

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}
fn time(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000 + n, 0).unwrap()
}
fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}
fn key(n: u128) -> PositionKey {
    PositionKey {
        instrument: id(n),
        listing: Some(id(n + 1000)),
        book: 1,
    }
}

fn terms(asset: Asset, currency: u128, multiplier: &str) -> Terms {
    Terms {
        asset,
        specification: id(90),
        currency: id(currency),
        money_scale: 2,
        quantity_scale: 2,
        multiplier: d(multiplier),
    }
}

fn event(n: u128, at: i64, fact: Fact) -> Event {
    Event {
        id: id(n),
        version: 1,
        effective_at: time(at),
        ordinal: 0,
        trade_date: None,
        settlement_date: None,
        provenance: Provenance {
            source: id(99),
            external_id: n.to_string(),
            evidence: format!("fixture/{n}"),
            observed_at: time(at),
        },
        action: Action::Apply { fact },
    }
}

fn trade(
    n: u128,
    at: i64,
    key: PositionKey,
    terms: Terms,
    quantity: &str,
    price: &str,
    fee: &str,
) -> Event {
    event(
        n,
        at,
        Fact::Trade {
            key,
            terms,
            quantity: d(quantity),
            price: d(price),
            charges: Some(d(fee)),
        },
    )
}

fn mark(key: PositionKey, currency: u128, kind: MarkKind, price: &str, n: u64) -> Mark {
    Mark {
        instrument: key.instrument,
        listing: key.listing,
        currency: id(currency),
        specification: id(90),
        kind,
        price: d(price),
        source: Source {
            provider: id(10),
            dataset: id(11),
            stream: 1,
        },
        observation: ObservationId::SourceSequence {
            scope: id(12),
            sequence: n,
        },
        revision: 0,
        effective_at: time(n as i64),
        recorded_at: time(n as i64 + 1),
        fresh_until: time(n as i64 + 10),
    }
}

#[test]
fn exact_fills_fractional_cost_charges_and_signed_closure() {
    let k = key(1);
    let t = terms(Asset::Equity, 50, "1");
    for (policy, remaining, gross, net, unreal) in [
        (Policy::FifoV1, 1200, 1000, 960, 600),
        (Policy::WeightedAverageV1, 1100, 900, 860, 700),
    ] {
        let mut book = Accounting::new(policy);
        for e in [
            trade(1, 1, k, t, "1.50", "10", "0.30"),
            trade(2, 2, k, t, "0.50", "14", "0.10"),
            trade(3, 3, k, t, "-1.00", "20", "0.20"),
        ] {
            book.apply(&e).unwrap();
        }
        let p = &book.positions[&k];
        assert_eq!(
            (
                p.units,
                p.gross_basis,
                p.net_basis().unwrap(),
                p.realized_gross,
                p.realized_net
            ),
            (100, remaining, remaining + 20, gross, net)
        );
        assert_eq!(book.cash[&id(50)].balance, -260);
        let valuation = value_position(k, p, mark(k, 50, MarkKind::Trade, "18", 4)).unwrap();
        assert_eq!(
            (
                valuation.value,
                valuation.gross_unrealized,
                valuation.net_unrealized
            ),
            (1800, unreal, Some(unreal - 20))
        );
        book.apply(&trade(4, 4, k, t, "-2.00", "18", "0.40"))
            .unwrap();
        assert_eq!(
            (
                book.positions[&k].units,
                book.positions[&k].net_basis().unwrap()
            ),
            (-100, 1780)
        );
        book.apply(&trade(5, 5, k, t, "1.50", "16", "0.30"))
            .unwrap();
        assert_eq!(
            (
                book.positions[&k].units,
                book.positions[&k].net_basis().unwrap()
            ),
            (50, 810)
        );
        book.apply(&trade(6, 6, k, t, "-0.50", "16", "0.10"))
            .unwrap();
        let p = &book.positions[&k];
        assert_eq!((p.units, p.gross_basis, p.open_charges), (0, 0, 0));
        assert!(p.lots.is_empty());
        assert_eq!(p.realized_net, book.cash[&id(50)].balance);
    }
}

#[test]
fn transfer_bonus_split_income_correction_and_known_cutoff() {
    let k = key(1);
    let t = terms(Asset::Equity, 50, "1");
    let e1 = trade(1, 10, k, t, "2", "10", "0.10");
    let e2 = event(
        2,
        20,
        Fact::TransferIn {
            key: k,
            terms: t,
            quantity: d("1"),
            gross: d("5"),
            charges: d("0.02"),
            acquired_at: time(1),
            movement: id(88),
        },
    );
    let e3 = event(
        3,
        21,
        Fact::TransferOut {
            key: k,
            terms: t,
            quantity: d("1"),
            gross: d("5"),
            charges: d("0.02"),
            movement: id(89),
        },
    );
    let e4 = event(
        4,
        22,
        Fact::Split {
            key: k,
            numerator: 2,
            denominator: 1,
            dates: CorporateDates::default(),
        },
    );
    let e5 = event(
        5,
        23,
        Fact::Bonus {
            key: k,
            additional: 1,
            for_units: 2,
            dates: CorporateDates::default(),
        },
    );
    let e6 = event(
        6,
        24,
        Fact::Income {
            key: k,
            currency: id(50),
            scale: 2,
            amount: d("1.25"),
            category: CashKind::Dividend,
            dates: CorporateDates::default(),
        },
    );
    let late = event(
        7,
        11,
        Fact::Cash {
            currency: id(50),
            scale: 2,
            amount: d("10"),
            category: CashKind::Opening,
            movement: None,
        },
    );
    let mut reverse = e5.clone();
    reverse.id = id(8);
    "8".clone_into(&mut reverse.provenance.external_id);
    reverse.action = Action::Reverse { previous: e5.id };
    let known = [
        (&e1, time(25)),
        (&e2, time(26)),
        (&e3, time(27)),
        (&e4, time(28)),
        (&e5, time(29)),
        (&e6, time(30)),
        (&late, time(31)),
        (&reverse, time(32)),
    ];
    let before = reconstruct(Policy::FifoV1, known, time(24), time(30)).unwrap();
    assert_eq!(
        (
            before.positions[&k].units,
            before.positions[&k].net_basis().unwrap()
        ),
        (600, 2010)
    );
    assert_eq!(
        (
            before.cash[&id(50)].income,
            before.cash[&id(50)].capital,
            before.cash[&id(50)].balance
        ),
        (125, 0, -1885)
    );
    let after = reconstruct(Policy::FifoV1, known, time(24), time(32)).unwrap();
    assert_eq!(
        (after.positions[&k].units, after.cash[&id(50)].balance),
        (400, -885)
    );
    assert_eq!(after.positions[&k].lots[0].acquired_at, time(10));
    assert_eq!(
        reconstruct(Policy::FifoV1, [known[0], known[0]], time(24), time(30)),
        Err(Fault::Conflict)
    );
    let mut book = after;
    let before = book.clone();
    let fractional_reverse = event(
        15,
        40,
        Fact::Split {
            key: k,
            numerator: 1,
            denominator: 3,
            dates: CorporateDates::default(),
        },
    );
    assert_eq!(
        book.apply(&fractional_reverse),
        Err(Fault::MissingSettlement)
    );
    assert_eq!(book, before);
    let rename = event(
        16,
        41,
        Fact::IdentityNotice {
            key: k,
            prior_identifier: "OLD".into(),
            replacement_identifier: "NEW".into(),
            dates: CorporateDates::default(),
        },
    );
    book.apply(&rename).unwrap();
    assert_eq!(book, before);

    let unsupported = event(
        17,
        42,
        Fact::Unsupported {
            key: Some(k),
            classification: "rights_issue".into(),
            details: "Entitlement allocation terms were unavailable".into(),
            dates: Some(CorporateDates::default()),
        },
    );
    book.apply(&unsupported).unwrap();
    assert_eq!(book.unsupported_events, 1);
    assert_eq!(book.positions, before.positions);
    assert_eq!(book.cash, before.cash);
    assert_eq!(
        reconstruct(
            Policy::FifoV1,
            known.into_iter().chain([(&unsupported, time(43))]),
            time(42),
            time(43),
        )
        .unwrap(),
        book
    );
}

#[test]
fn derivatives_bond_nav_fx_and_temporal_marks() {
    let mut a = Accounting::new(Policy::FifoV1);
    let future = key(1);
    let ft = terms(Asset::Future, 50, "10");
    a.apply(&trade(1, 1, future, ft, "2", "100", "0")).unwrap();
    a.apply(&event(
        2,
        2,
        Fact::Variation {
            key: future,
            terms: ft,
            settlement_price: d("105"),
            observed_cash: d("100"),
        },
    ))
    .unwrap();
    a.apply(&trade(3, 3, future, ft, "-1", "108", "0")).unwrap();
    assert_eq!(a.positions[&future].unsettled, 3000);
    let future_mark = value_position(
        future,
        &a.positions[&future],
        mark(future, 50, MarkKind::Settlement, "110", 4),
    )
    .unwrap();
    assert_eq!(
        (
            future_mark.value,
            future_mark.notional,
            future_mark.gross_unrealized
        ),
        (8000, 110000, 5000)
    );
    a.apply(&event(
        4,
        4,
        Fact::Variation {
            key: future,
            terms: ft,
            settlement_price: d("110"),
            observed_cash: d("80"),
        },
    ))
    .unwrap();
    assert_eq!(
        (
            a.cash[&id(50)].variation,
            a.positions[&future].realized_net,
            a.positions[&future].unsettled
        ),
        (18000, 18000, 0)
    );
    let option = key(2);
    let ot = terms(Asset::Option, 50, "50");
    a.apply(&trade(5, 5, option, ot, "-2", "3.50", "1"))
        .unwrap();
    a.apply(&event(
        6,
        6,
        Fact::CloseContract {
            key: option,
            terms: ot,
            close_price: d("0"),
            charges: Some(d("0")),
        },
    ))
    .unwrap();
    assert_eq!(a.positions[&option].realized_net, 34900);
    let bond = key(3);
    let bt = terms(Asset::Bond, 50, "10");
    a.apply(&trade(7, 7, bond, bt, "1", "96", "0")).unwrap();
    let dirty = value_position(
        bond,
        &a.positions[&bond],
        mark(
            bond,
            50,
            MarkKind::CleanBond {
                accrued_per_quote_unit: d("1.25"),
            },
            "97",
            8,
        ),
    )
    .unwrap();
    assert_eq!((dirty.value, dirty.gross_unrealized), (98250, 2250));
    let fund = key(4);
    let mt = terms(Asset::FundNav, 51, "1");
    a.apply(&trade(8, 8, fund, mt, "1.25", "20", "0")).unwrap();
    a.apply(&event(
        9,
        9,
        Fact::Fx {
            from: id(50),
            to: id(51),
            from_scale: 2,
            to_scale: 2,
            sold: d("10"),
            received: d("25"),
            rate: d("2.5"),
        },
    ))
    .unwrap();
    let mut book = ValuationBook::new(&a, id(50), 2).unwrap();
    assert_eq!(
        book.total(time(20), time(21)).unwrap(),
        Availability::Missing
    );
    let future_mark = mark(future, 50, MarkKind::Settlement, "110", 10);
    book.mark(future, future_mark, time(20), time(21)).unwrap();
    book.mark(
        bond,
        mark(bond, 50, MarkKind::DirtyBond, "98.25", 10),
        time(20),
        time(21),
    )
    .unwrap();
    assert_eq!(
        book.mark(
            fund,
            mark(fund, 51, MarkKind::Trade, "22", 10),
            time(20),
            time(21)
        ),
        Err(Fault::Unsupported)
    );
    let nav = mark(fund, 51, MarkKind::Nav, "22", 10);
    assert!(book.mark(fund, nav, time(20), time(21)).unwrap());
    assert!(!book.mark(fund, nav, time(20), time(21)).unwrap());
    assert!(book.keys_for(id(999)).is_empty());
    assert_eq!(
        book.total(time(20), time(21)).unwrap(),
        Availability::Missing
    );
    book.fx(
        FxMark {
            from: id(51),
            to: id(50),
            source: nav.source,
            observation: nav.observation,
            revision: 0,
            effective_at: time(10),
            recorded_at: time(11),
            fresh_until: time(20),
            rate: d("0.4"),
        },
        time(20),
        time(21),
    )
    .unwrap();
    assert_eq!(
        book.total(time(20), time(21)).unwrap(),
        Availability::Available(d("552.50"))
    );
    assert_eq!(
        book.total(time(20), time(10)).unwrap(),
        Availability::Missing
    );
    assert_eq!(book.total(time(21), time(22)).unwrap(), Availability::Stale);
}

#[test]
fn arithmetic_ties_and_overflow_are_checked_before_state_mutates() {
    let mut b = Accounting::new(Policy::FifoV1);
    let k = key(2);
    let t = terms(Asset::Equity, 50, "1");
    // 0.5 times 0.01 is exactly half a minor unit, which rounds to even zero.
    b.apply(&trade(1, 1, k, t, "0.50", "0.01", "0")).unwrap();
    b.apply(&trade(2, 2, k, t, "0.50", "0.03", "0")).unwrap();
    assert_eq!(b.positions[&k].gross_basis, 2);
    let prior = b.clone();
    let mut large = trade(3, 3, k, t, "1", "1", "0");
    if let Action::Apply {
        fact: Fact::Trade { price, .. },
    } = &mut large.action
    {
        *price = Decimal::new(i128::MAX, 0);
    }
    assert_eq!(b.apply(&large), Err(Fault::Overflow));
    assert_eq!(b, prior);
    let encoded = serde_json::to_vec(&large).unwrap();
    assert_eq!(serde_json::from_slice::<Event>(&encoded).unwrap(), large);
}

#[test]
fn randomized_cash_conservation_and_independent_fifo_reference() {
    for seed in [43_u64, 101, 57_321, 5_167_931] {
        let k = key(1);
        let t = terms(Asset::Equity, 50, "1");
        let mut rng = seed;
        let mut book = Accounting::new(Policy::FifoV1);
        let mut costs: Vec<i128> = Vec::new();
        let (mut gross, mut cash) = (0, 0);
        let mut events = Vec::new();
        for i in 1..=512 {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            let price = i128::from((rng >> 32) % 100 + 1);
            let buy = costs.is_empty() || (rng >> 48) % 2 == 0;
            if buy {
                costs.push(price);
                cash -= price;
            } else {
                gross += price - costs.remove(0);
                cash += price;
            }
            let e = trade(
                i as u128,
                i,
                k,
                t,
                if buy { "1" } else { "-1" },
                &price.to_string(),
                "0",
            );
            book.apply(&e).unwrap();
            let p = &book.positions[&k];
            assert_eq!(
                (
                    p.units,
                    p.gross_basis,
                    p.realized_gross,
                    book.cash[&id(50)].balance
                ),
                (
                    costs.len() as i128 * 100,
                    costs.iter().sum::<i128>() * 100,
                    gross * 100,
                    cash * 100
                ),
                "seed {seed}, event {i}"
            );
            events.push(e);
        }
        let replay = reconstruct(
            Policy::FifoV1,
            events.iter().map(|e| (e, time(600))),
            time(600),
            time(600),
        )
        .unwrap();
        assert_eq!(book, replay, "seed {seed}");
    }
}

#[test]
fn fixed_coupon_requires_authoritative_period_and_rounds_once() {
    let date = |m, d| chrono::NaiveDate::from_ymd_opt(2024, m, d).unwrap();
    let period = CouponPeriod {
        face_per_quote_unit: d("100"),
        annual_rate: d("0.05"),
        from: date(1, 1),
        until: date(7, 1),
        day_count: DayCount::Actual360,
    };
    assert_eq!(period.accrued_at(date(1, 31), 6).unwrap(), d("0.416667"));
    assert_eq!(
        CouponPeriod {
            day_count: DayCount::Actual365Fixed,
            ..period
        }
        .accrued_at(date(1, 31), 6)
        .unwrap(),
        d("0.410959")
    );
    assert_eq!(
        CouponPeriod {
            day_count: DayCount::ThirtyE360,
            from: date(1, 31),
            ..period
        }
        .accrued_at(date(2, 29), 6)
        .unwrap(),
        d("0.402778")
    );
    assert_eq!(period.accrued_at(date(8, 1), 2), Err(Fault::Invalid));
    assert_eq!(
        CouponPeriod {
            annual_rate: d("-0.01"),
            ..period
        }
        .accrued_at(date(1, 31), 2),
        Err(Fault::Invalid)
    );
}

#[test]
fn historical_mark_and_currency_translation_preserve_scope() {
    use parity_db::{
        analytics::{Method, SeriesKey, SessionKind},
        history::{StoredObservation, Trade},
    };
    let k = key(2);
    let fixture = mark(k, 50, MarkKind::Trade, "10.25", 2);
    let series = SeriesKey {
        instrument: k.instrument,
        listing: k.listing,
        source: fixture.source,
        method: Method::Trades,
        calendar: id(700),
        calendar_revision: 1,
        session_kind: SessionKind::Regular,
        specification: fixture.specification,
        price_scale: 2,
        quantity_scale: 2,
    };
    let sample = StoredObservation::Trade(Trade {
        id: fixture.observation,
        exchange: time(2),
        provider: None,
        received: time(3),
        trading_date: time(2).date_naive(),
        price: 1025,
        quantity: 500,
    });
    assert_eq!(
        Mark::from_historical_trade(series, fixture.currency, &sample, time(3), time(12)).unwrap(),
        fixture
    );
    let fx = FxMark {
        from: id(50),
        to: id(51),
        source: fixture.source,
        observation: fixture.observation,
        revision: 0,
        effective_at: time(2),
        recorded_at: time(3),
        fresh_until: time(12),
        rate: d("0.400"),
    };
    let current = FxMark {
        rate: d("0.432"),
        effective_at: time(5),
        recorded_at: time(6),
        ..fx
    };
    assert_eq!(
        currency_translation(d("100.39"), 2, fx, current).unwrap(),
        d("3.21")
    );
    assert_eq!(
        currency_translation(d("100"), 2, current, fx),
        Err(Fault::Invalid)
    );
}

#[test]
fn randomized_weighted_cents_match_independent_decimal_pool() {
    use bigdecimal::{BigDecimal, RoundingMode};
    fn allocate(total: i128, units: i128, held: i128) -> i128 {
        let ratio = BigDecimal::from(total) * BigDecimal::from(units) / BigDecimal::from(held);
        i128::try_from(
            ratio
                .with_scale_round(0, RoundingMode::HalfEven)
                .into_bigint_and_scale()
                .0,
        )
        .unwrap()
    }
    for seed in [9_u64, 713, 804_617] {
        let (k, t) = (key(1), terms(Asset::Equity, 50, "1"));
        let mut book = Accounting::new(Policy::WeightedAverageV1);
        let (mut units, mut basis, mut fees, mut net, mut cash) = (0_i128, 0, 0, 0, 0);
        let mut n = seed;
        let mut events = Vec::new();
        for i in 1..=300 {
            n = n.wrapping_mul(6364136223846793005).wrapping_add(1);
            let quantity = i128::from((n >> 28) % 60 + 1);
            let price = i128::from((n >> 40) % 25 + 1);
            let fee = i128::from((n >> 52) % 9);
            let buy = units == 0 || n >> 63 == 0;
            let amount = if buy { quantity } else { units.min(quantity) };
            let value = amount * price;
            if buy {
                units += amount;
                basis += value;
                fees += fee;
                cash -= value + fee;
            } else {
                let closed = allocate(basis, amount, units);
                let charged = allocate(fees, amount, units);
                units -= amount;
                basis -= closed;
                fees -= charged;
                cash += value - fee;
                net += value - closed - charged - fee;
            }
            let entry = event(
                i as u128,
                i,
                Fact::Trade {
                    key: k,
                    terms: t,
                    quantity: Decimal::new(if buy { amount } else { -amount }, 2),
                    price: Decimal::new(price, 0),
                    charges: Some(Decimal::new(fee, 2)),
                },
            );
            book.apply(&entry).unwrap();
            let p = &book.positions[&k];
            assert_eq!(
                (
                    p.units,
                    p.gross_basis,
                    p.open_charges,
                    p.realized_net,
                    book.cash[&id(50)].balance
                ),
                (units, basis, fees, net, cash),
                "weighted seed {seed}, event {i}"
            );
            assert_eq!(
                (
                    p.lots.iter().map(|lot| lot.gross).sum::<i128>(),
                    p.lots.iter().map(|lot| lot.charges).sum::<i128>()
                ),
                (basis, fees)
            );
            assert_eq!(cash + basis + fees, net);
            events.push(entry);
        }
        assert_eq!(
            reconstruct(
                Policy::WeightedAverageV1,
                events.iter().map(|entry| (entry, time(1000))),
                time(1000),
                time(1000)
            )
            .unwrap(),
            book
        );
    }
}
