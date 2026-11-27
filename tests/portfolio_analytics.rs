use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use parity_db::{
    execution::Account,
    history::ObservationId,
    market_data::{Decimal, Source},
    portfolio::{DayCount, FxMark, PositionKey, analytics::*},
};
use uuid::Uuid;

mod portfolio_analytics_perf;

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

fn at(day: i64) -> DateTime<Utc> {
    DateTime::UNIX_EPOCH + TimeDelta::days(day)
}

fn period(start: i64, end: i64) -> Period {
    Period::new(at(start), at(end)).unwrap()
}

fn d(n: i128) -> Decimal {
    Decimal::new(n, 2)
}

fn close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 1e-9 * expected.abs().max(1.0),
        "{actual} != {expected}"
    );
}

fn series(data: &[f64]) -> ReturnSeries {
    timed_series(
        data.iter()
            .copied()
            .enumerate()
            .map(|(i, value)| (i as i64, value)),
    )
}

fn timed_series(data: impl IntoIterator<Item = (i64, f64)>) -> ReturnSeries {
    ReturnSeries::new(
        id(1),
        ReturnConvention::NetTotal,
        data.into_iter()
            .map(|(day, value)| ReturnObservation {
                period: period(day, day + 1),
                value,
            })
            .collect(),
    )
    .unwrap()
}

#[test]
fn exact_boundary_compounding_dietz_and_liquidation() {
    let book = InvestmentPeriod {
        period: period(0, 10),
        opening: 10_000,
        closing: 17_600,
    };
    let flow = ExternalFlow {
        time: at(5),
        amount: 5_000,
    };
    let boundary = FlowBoundary {
        flow,
        before: 11_000,
        after: 16_000,
    };
    assert_eq!(book.absolute(&[flow]).unwrap(), 2_600);
    close(book.modified_dietz(&[flow]).unwrap(), 2_600.0 / 12_500.0);
    close(book.time_weighted(&[flow], &[boundary]).unwrap(), 0.21);
    assert_eq!(book.time_weighted(&[flow], &[]), Err(Issue::Missing));
    assert_eq!(
        book.time_weighted(
            &[flow],
            &[FlowBoundary {
                after: 15_999,
                ..boundary
            }]
        ),
        Err(Issue::Conflict)
    );
    assert_eq!(annualized(0.21, book.period, 365), Err(Issue::Insufficient));
    close(annualized(0.21, period(0, 730), 365).unwrap(), 0.10);
    let liquidated = InvestmentPeriod { closing: 0, ..book };
    let withdrawal = ExternalFlow {
        time: at(10),
        amount: -11_000,
    };
    close(
        liquidated
            .time_weighted(
                &[withdrawal],
                &[FlowBoundary {
                    flow: withdrawal,
                    before: 11_000,
                    after: 0,
                }],
            )
            .unwrap(),
        0.10,
    );
    assert_eq!(
        InvestmentPeriod {
            opening: -1,
            ..book
        }
        .holding_period(),
        Err(Issue::Undefined)
    );
    let aligned = series(&[0.10, 0.10, -0.5, 1.0]);
    close(aligned.cumulative().unwrap(), 0.21);
    close(aligned.rolling(2).unwrap()[1].value, -0.45);
    close(
        aligned.calendar(&[period(0, 2), period(2, 4)]).unwrap()[1].value,
        0.0,
    );
    assert_eq!(
        timed_series([(0, 0.1), (2, 0.2)]).cumulative(),
        Err(Issue::Missing)
    );
}

#[test]
fn irregular_xirr_and_ambiguous_flows() {
    let solve = |values: &[(i64, i128)]| {
        let cash: Vec<_> = values
            .iter()
            .map(|&(day, amount)| DatedCash {
                date: at(day).date_naive(),
                amount,
            })
            .collect();
        xirr(&cash)
    };
    let root = solve(&[(0, -100_000), (182, 17_500), (460, 90_000)]).unwrap();
    // Independently generated with Python decimal (50 digit precision).
    close(root.annual_rate, 0.065_868_197_861_917_42);
    assert!(root.relative_residual < 1e-10);
    close(solve(&[(0, -100), (365, 110)]).unwrap().annual_rate, 0.10);
    close(
        solve(&[(0, -10_i128.pow(36)), (365, 8 * 10_i128.pow(35))])
            .unwrap()
            .annual_rate,
        -0.20,
    );
    assert!(matches!(
        solve(&[(0, -10_000), (365, 23_000), (730, -13_200)]),
        Err(Issue::AmbiguousRoot)
    ));
    assert!(matches!(solve(&[(0, -1), (365, -2)]), Err(Issue::NoRoot)));
    assert!(matches!(solve(&[(0, -1), (0, 1)]), Err(Issue::Undefined)));
    assert!(matches!(
        solve(&[(0, -100), (1, 300)]),
        Err(Issue::OutsideDomain)
    ));
}

#[test]
fn moments_alignment_risk_contributions_and_ratios() {
    let a = series(&[-0.10, 0.0, 0.10, 0.20]);
    let b = series(&[-0.05, 0.0, 0.05, 0.10]);
    let zero = series(&[0.0; 4]);
    let sampling = Sampling {
        periods_per_year: 4,
        minimum: 2,
    };
    let stats = statistics(&a, sampling, 0.0).unwrap();
    close(stats.arithmetic_mean, 0.05);
    close(stats.geometric_mean, 1.188_f64.powf(0.25) - 1.0);
    close(stats.population_variance, 0.0125);
    close(stats.sample_variance, 1.0 / 60.0);
    close(stats.semivariance_below_mean, 0.00625);
    close(stats.skewness.unwrap(), 0.0);
    close(stats.excess_kurtosis.unwrap(), -1.36);
    let pair = dependence(&a, &b).unwrap();
    close(pair.sample_covariance, 1.0 / 120.0);
    close(pair.correlation.unwrap(), 1.0);
    assert_eq!(
        dependence(&a, &zero).unwrap().correlation,
        Err(Issue::Undefined)
    );
    assert!(matches!(
        dependence(&a, &timed_series([(10, 0.1)])),
        Err(Issue::Insufficient)
    ));
    let portfolio = portfolio_risk(&[&a, &b], &[0.25, 0.75], sampling).unwrap();
    close(portfolio.volatility, 0.625 * (4.0_f64 / 60.0).sqrt());
    close(
        portfolio.component.unwrap().iter().sum(),
        portfolio.volatility,
    );
    close(portfolio.diversification_ratio.unwrap(), 1.0);
    let risk = benchmark_risk(BenchmarkInputs {
        benchmark: id(2),
        risk_free_source: id(3),
        portfolio: &a,
        reference: &b,
        risk_free: &zero,
        sampling,
        minimum_acceptable: 0.0,
        minimum_calmar_days: 1,
    })
    .unwrap();
    close(risk.beta.unwrap(), 2.0);
    close(risk.sharpe.unwrap(), (0.60_f64).sqrt());
    close(risk.sortino.unwrap(), 2.0);
    close(risk.treynor.unwrap(), 0.1);
    close(risk.jensen_alpha.unwrap(), 0.0);
    close(risk.omega.unwrap(), 3.0);
    close(risk.tracking_error, (1.0_f64 / 60.0).sqrt());
    close(risk.information_ratio.unwrap(), (0.60_f64).sqrt());
    close(risk.upside_capture.unwrap(), 2.0);
    close(risk.downside_capture.unwrap(), 2.0);
    close(risk.mean_active_return, 0.025);
    close(
        rolling_correlation(&a, &b, 3).unwrap()[1].value.unwrap(),
        1.0,
    );
    assert!(matches!(
        statistics(&series(&[1e308, 0.0]), sampling, 0.0),
        Err(Issue::Overflow)
    ));
}

#[test]
fn rolling_incremental_matches_independent_window_recalculation() {
    for seed in [17_u64, 19119, 410_159] {
        let mut rng = seed;
        let data: Vec<_> = (0..768)
            .map(|_| {
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                ((rng >> 42) % 501) as f64 / 10_000.0 - 0.025
            })
            .collect();
        let input = series(&data);
        for window in [2, 31, 128] {
            let actual = rolling_volatility(
                &input,
                window,
                Sampling {
                    periods_per_year: 252,
                    minimum: 2,
                },
            )
            .unwrap();
            for (i, values) in data.windows(window).enumerate() {
                let avg = values.iter().sum::<f64>() / window as f64;
                let ss: f64 = values.iter().map(|x| (x - avg).powi(2)).sum();
                let expected = (252.0 * ss / (window - 1) as f64).sqrt();
                assert!(
                    (actual[i].value.unwrap() - expected).abs() < 1e-8,
                    "seed {seed}, window {window}, offset {i}"
                );
            }
        }
    }
}

#[test]
fn drawdown_recovery_and_walk_forward_tail_loss() {
    let sample = series(&[0.25, -0.20, 0.25, -0.36, 0.20]);
    let result = drawdowns(&sample).unwrap();
    assert_eq!(result.episodes.len(), 2);
    assert_eq!(result.episodes[0].recovered, Some(at(3)));
    assert_eq!(result.maximum.trough, at(4));
    assert_eq!(result.maximum.recovered, None);
    close(result.maximum.loss, 0.36);
    close(result.current_loss, 0.232);
    close(result.episodes[0].recovery_seconds().unwrap(), 86_400.0);
    close(
        rolling_drawdown(&sample, 2).unwrap()[1].value.unwrap(),
        0.20,
    );
    let losses: Vec<_> = (1..=100).map(f64::from).collect();
    let historical = tail_risk(
        &losses,
        0.95,
        LossUnit::ReportingCurrency,
        TailModel::Historical,
        true,
    )
    .unwrap();
    close(historical.var, 95.0);
    close(historical.expected_shortfall, 98.0);
    let normal = tail_risk(
        &losses,
        0.95,
        LossUnit::ReportingCurrency,
        TailModel::NormalLinear,
        false,
    )
    .unwrap();
    close(normal.var, 98.219_657_799_803_04);
    assert!(
        (normal.expected_shortfall - 110.342_376_063_550_89).abs()
            < 1e-7 * normal.expected_shortfall
    );
    assert!(matches!(
        tail_risk(
            &losses,
            0.95,
            LossUnit::ReportingCurrency,
            TailModel::NormalLinear,
            true
        ),
        Err(Issue::Incompatible)
    ));
    let mut sample = vec![0.0; 20];
    sample.push(-0.1);
    let exceptions = backtest_var(&series(&sample), 20, 0.95).unwrap();
    assert_eq!(exceptions.len(), 1);
    close(exceptions[0].loss, 0.1);
    close(exceptions[0].prior_var, 0.0);
}

#[test]
fn fixed_income_and_derivative_terms() {
    let settlement = NaiveDate::from_ymd_opt(2025, 1, 1).unwrap();
    let maturity = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let cash = [BondPayment {
        date: maturity,
        coupon: d(500),
        principal: d(10_000),
    }];
    let schedule = BondSchedule {
        specification: id(8),
        settlement,
        maturity,
        day_count: DayCount::Actual365Fixed,
        payments_per_year: 1,
        principal: d(10_000),
        payments: &cash,
    };
    let risk = schedule.risk(d(9950), d(50)).unwrap();
    close(risk.yield_to_maturity.annual_rate, 0.05);
    close(risk.macaulay_years, 1.0);
    close(risk.modified_years, 20.0 / 21.0);
    close(risk.dv01, 1.0 / 105.0);
    close(risk.convexity, 800.0 / 441.0);
    close(
        portfolio_duration(&[
            DurationHolding {
                dirty_market_value: 200.0,
                modified_years: 1.0,
            },
            DurationHolding {
                dirty_market_value: 100.0,
                modified_years: 4.0,
            },
        ])
        .unwrap(),
        2.0,
    );
    let payoff = ExpirySettlement {
        specification: id(2),
        settlement_evidence: id(3),
        convention: CashPayoff::Put,
        underlying: d(925),
        reference: d(1000),
        signed_units: Decimal::new(-2, 0),
        multiplier: Decimal::new(25, 0),
        currency: ReportingCurrency {
            id: id(1),
            scale: 2,
        },
    };
    assert_eq!(payoff.payoff().unwrap(), d(-3750));
    assert_eq!(
        ExpirySettlement {
            convention: CashPayoff::Call,
            ..payoff
        }
        .payoff()
        .unwrap(),
        d(0)
    );
    let delta = Sensitivity {
        contract: id(21),
        specification: id(22),
        underlying: id(23),
        model: id(24),
        evidence: id(25),
        unit: id(26),
        kind: SensitivityKind::Delta,
        currency: id(1),
        observed_at: at(1),
        recorded_at: at(1),
        valid_until: at(3),
        per_quote_unit: 0.25,
        signed_quantity: Decimal::new(-2, 0),
        multiplier: Decimal::new(20, 0),
    };
    close(
        *aggregate_sensitivities(&[delta], at(2), at(2))
            .unwrap()
            .values()
            .next()
            .unwrap(),
        -10.0,
    );
    assert!(matches!(
        aggregate_sensitivities(&[delta], at(4), at(4)),
        Err(Issue::Stale)
    ));
}

#[test]
fn attribution_and_scenario_reconcile() {
    let parts = [
        PnlContribution {
            instrument: Some(id(1)),
            asset_class: Some(id(2)),
            sector: Some(id(3)),
            amounts: PnlComponents {
                realized: 30,
                unrealized_change: 10,
                income: 5,
                costs: 3,
                fx: -2,
            },
        },
        PnlContribution {
            instrument: None,
            asset_class: None,
            sector: None,
            amounts: PnlComponents {
                income: 5,
                ..PnlComponents::default()
            },
        },
    ];
    assert_eq!(
        pnl_attribution(&parts, 45).unwrap().total.net().unwrap(),
        45
    );
    assert!(matches!(pnl_attribution(&parts, 46), Err(Issue::Conflict)));
    let buckets = [
        AttributionBucket {
            group: id(5),
            portfolio_weight: 0.6,
            benchmark_weight: 0.5,
            portfolio_return: 0.10,
            benchmark_return: 0.08,
        },
        AttributionBucket {
            group: id(6),
            portfolio_weight: 0.4,
            benchmark_weight: 0.5,
            portfolio_return: -0.05,
            benchmark_return: 0.02,
        },
    ];
    let first = brinson_bhb(period(0, 1), id(7), [0.04, 0.05], &buckets).unwrap();
    close(first.groups[&id(5)].allocation, 0.008);
    let second = brinson_bhb(period(1, 2), id(7), [0.04, 0.05], &buckets).unwrap();
    let linked = link_brinson(&[first, second]).unwrap();
    close(linked.active_return, -0.0209);
    close(linked.discrepancy, 0.0);
    let fx = FxMark {
        from: id(20),
        to: id(1),
        source: Source {
            provider: id(40),
            dataset: id(41),
            stream: 1,
        },
        observation: ObservationId::SourceSequence {
            scope: id(40),
            sequence: 1,
        },
        revision: 0,
        effective_at: at(1),
        recorded_at: at(1),
        fresh_until: at(5),
        rate: d(120),
    };
    let output = fx_contribution(
        d(1000),
        d(1100),
        fx,
        FxMark {
            rate: d(130),
            effective_at: at(2),
            recorded_at: at(2),
            ..fx
        },
        2,
    )
    .unwrap();
    assert_eq!(
        (
            output.local_at_opening_fx,
            output.fx_on_closing_value,
            output.total_reporting_change
        ),
        (d(120), d(110), d(230))
    );
    let holding = ExposureLine {
        account: Account {
            id: id(4),
            tenant: id(5),
        },
        key: Some(PositionKey {
            instrument: id(6),
            listing: None,
            book: 1,
        }),
        class: ExposureClass::Equity,
        local_currency: id(1),
        classification: None,
        economic: 10_000,
        market: Some(10_000),
        contract_notional: None,
        premium: None,
        invested_basis: 8_000,
        derivative_cash: 0,
    };
    let mut exposure = Exposure {
        currency: ReportingCurrency {
            id: id(1),
            scale: 2,
        },
        lines: vec![holding],
        total: ExposureTotal::default(),
        conversion_rounding: 0,
        by_class: BTreeMap::new(),
        by_instrument: BTreeMap::new(),
        by_currency: BTreeMap::new(),
        by_sector: BTreeMap::new(),
        by_industry: BTreeMap::new(),
        by_geography: BTreeMap::new(),
        by_counterparty: BTreeMap::new(),
        by_maturity: BTreeMap::new(),
        by_expiry: BTreeMap::new(),
    };
    let applied = scenario(
        &exposure,
        Scenario {
            shocks: &[Shock {
                target: ShockTarget::Class(ExposureClass::Equity),
                change: -0.15,
            }],
            rate_shift: 0.0,
            bond_risk: &HashMap::new(),
            allocation: &HashMap::from([(id(6), 2.0)]),
        },
    )
    .unwrap();
    close(applied.economic_after_supported, 170.0);
    close(applied.market_change_supported, -30.0);
    assert_eq!(exposure.lines[0].economic, 10_000);
    exposure.lines[0].class = ExposureClass::Option;
    exposure.lines[0].market = None;
    assert_eq!(
        scenario(
            &exposure,
            Scenario {
                shocks: &[],
                rate_shift: 0.0,
                bond_risk: &HashMap::new(),
                allocation: &HashMap::new(),
            }
        )
        .unwrap()
        .unsupported_lines,
        1
    );
    let positions = BTreeMap::from([(id(2), 600), (id(3), 400)]);
    let concentration = concentration(&positions, 1).unwrap();
    close(concentration.hhi, 0.52);
    close(concentration.top_share, 0.6);
}
