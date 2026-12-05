use crate::portfolio::Asset;
use chrono::TimeDelta;

use super::*;
use crate::{
    history::ObservationId,
    market_data::Source,
    portfolio::{Action, MarkKind, Provenance, Terms, analytics::exposures, reconstruct},
};

fn id(value: u128) -> Uuid {
    Uuid::from_u128(value)
}
fn at(second: i64) -> DateTime<Utc> {
    DateTime::UNIX_EPOCH + TimeDelta::seconds(second)
}
fn money(minor: i128) -> Decimal {
    Decimal::new(minor, 2)
}
fn journal(account: u128, entries: Vec<JournalEntry>) -> CapturedJournal {
    CapturedJournal {
        revision: BookRevision {
            scope: Scope {
                portfolio: id(account + 100),
                account: Account {
                    tenant: id(99),
                    id: id(account),
                },
            },
            version: entries.len() as i64,
        },
        policy: Policy::FifoV1,
        entries,
    }
}

fn entry(n: u128, effective: i64, recorded: i64, fact: Fact) -> JournalEntry {
    JournalEntry {
        sequence: n as i64,
        recorded_at: at(recorded),
        event: Event {
            id: id(n),
            version: 1,
            effective_at: at(effective),
            ordinal: 0,
            trade_date: None,
            settlement_date: None,
            provenance: Provenance {
                source: id(8),
                external_id: format!("fixture/{n}"),
                evidence: format!("evidence/{n}"),
                observed_at: at(effective),
            },
            action: Action::Apply { fact },
        },
    }
}

fn cash(amount: i128, currency: Uuid, category: CashKind, movement: Option<Uuid>) -> Fact {
    Fact::Cash {
        amount: money(amount),
        currency,
        scale: 2,
        category,
        movement,
    }
}

fn run(
    books: &[CapturedJournal],
    inputs: &[EvidenceIndex],
    cuts: &[DateTime<Utc>],
    knowledge: Knowledge,
) -> Analysis<HistoricalValuation> {
    build_valuation(
        books,
        &HistoricalRequest {
            scopes: &[],
            cuts,
            knowledge,
            currency: ReportingCurrency {
                id: id(50),
                scale: 2,
            },
            operation: AnalyticalUse::Internal,
            evidence: &[],
        },
        inputs,
    )
}

#[test]
fn historical_terms_and_restatements_follow_both_clocks() {
    let key = PositionKey {
        instrument: id(60),
        listing: Some(id(61)),
        book: 1,
    };
    let terms = Terms {
        asset: Asset::Equity,
        specification: id(71),
        currency: id(50),
        money_scale: 2,
        quantity_scale: 0,
        multiplier: Decimal::new(1, 0),
    };
    let trade = |price| Fact::Trade {
        key,
        terms,
        quantity: Decimal::new(2, 0),
        price: money(price),
        charges: Some(money(0)),
    };
    let mut update = entry(3, 10, 45, trade(900));
    update.event.action = Action::Replace {
        previous: id(2),
        fact: trade(900),
    };
    let book = journal(
        1,
        vec![
            entry(1, 1, 2, cash(10_000, id(50), CashKind::Deposit, None)),
            entry(2, 10, 12, trade(1000)),
            update,
        ],
    );
    let mark = Mark {
        instrument: key.instrument,
        listing: key.listing,
        currency: id(50),
        specification: terms.specification,
        source: Source {
            provider: id(40),
            dataset: id(41),
            stream: 1,
        },
        observation: ObservationId::SourceSequence {
            scope: id(42),
            sequence: 1,
        },
        revision: 0,
        effective_at: at(15),
        recorded_at: at(16),
        fresh_until: at(60),
        kind: MarkKind::Trade,
        price: money(1200),
    };
    let correction = Mark {
        price: money(1150),
        recorded_at: at(40),
        revision: 1,
        ..mark
    };
    let future = Mark {
        price: money(3000),
        effective_at: at(55),
        recorded_at: at(55),
        ..mark
    };
    let books = [book];
    let inputs = [EvidenceIndex::new(&[correction, mark, future], &[]).unwrap()];
    let as_known = run(
        &books,
        &inputs,
        &[at(20), at(35), at(50), at(70)],
        Knowledge::AsKnown,
    )
    .unwrap();
    assert_eq!(
        as_known.points.iter().map(|x| x.value).collect::<Vec<_>>(),
        vec![
            Ok(money(10_400)),
            Ok(money(10_400)),
            Ok(money(10_500)),
            Err(Issue::Stale)
        ]
    );
    let restated = run(
        &books,
        &inputs,
        &[at(20), at(30)],
        Knowledge::Restated {
            known_through: at(50),
        },
    )
    .unwrap();
    assert_eq!(restated.points[0].value, Ok(money(10_500)));
    assert_eq!(
        restated.final_accounts[0].accounting.positions[&key].gross_basis,
        1800
    );
    assert_eq!(restated.final_accounts[0].positions[&key].0.revision, 1);
    let exposure = exposures(&restated, &[]).unwrap();
    assert_eq!(exposure.total.economic, 10_500);
    assert_eq!(exposure.total.net_market, 2_300);
    assert_eq!(exposure.conversion_rounding, 0);
    assert_eq!(
        restated.final_accounts[0].accounting,
        reconstruct(
            books[0].policy,
            books[0].entries.iter().map(|x| (&x.event, x.recorded_at)),
            at(30),
            at(50)
        )
        .unwrap()
    );
    let missing = run(&books, &inputs, &[at(14)], Knowledge::AsKnown).unwrap();
    assert_eq!(missing.points[0].value, Err(Issue::Missing));
}

#[test]
fn consolidated_cash_and_source_identity_avoid_double_counting() {
    let first = journal(
        1,
        vec![
            entry(1, 1, 1, cash(10_000, id(50), CashKind::Deposit, None)),
            entry(
                2,
                5,
                5,
                cash(-3000, id(50), CashKind::Transfer, Some(id(65))),
            ),
        ],
    );
    let second = journal(
        2,
        vec![
            entry(
                3,
                5,
                5,
                cash(3000, id(50), CashKind::Transfer, Some(id(65))),
            ),
            entry(4, 6, 6, cash(5000, id(50), CashKind::Deposit, None)),
        ],
    );
    let books = [first, second];
    let inputs = [
        EvidenceIndex::new(&[], &[]).unwrap(),
        EvidenceIndex::new(&[], &[]).unwrap(),
    ];
    let result = run(&books, &inputs, &[at(2), at(6)], Knowledge::AsKnown).unwrap();
    assert_eq!(result.points[1].value, Ok(money(15_000)));
    let flows = result.external_flows.as_ref().unwrap();
    assert_eq!(flows.len(), 1);
    assert_eq!(flows[0].amount, 5000);
    let twr = result
        .net_total_returns(&[FlowBoundary {
            flow: flows[0],
            before: 10_000,
            after: 15_000,
        }])
        .unwrap();
    assert_eq!(twr.cumulative().unwrap(), 0.0);
    assert!(matches!(
        run(
            &books[..1],
            &inputs[..1],
            &[at(2), at(6)],
            Knowledge::AsKnown
        )
        .unwrap()
        .external_flows,
        Err(Issue::Incomplete)
    ));
    let duplicate = journal(3, vec![books[0].entries[0].clone()]);
    assert!(matches!(
        run(
            &[duplicate, journal(1, books[0].entries.clone())],
            &inputs,
            &[at(2)],
            Knowledge::AsKnown
        ),
        Err(Issue::Conflict)
    ));
}

#[test]
fn consolidated_currency_selection_keeps_account_authority() {
    let book = journal(
        1,
        vec![entry(
            1,
            1,
            1,
            cash(10_000, id(51), CashKind::Deposit, None),
        )],
    );
    let rate = FxMark {
        from: id(51),
        to: id(50),
        source: Source {
            provider: id(41),
            dataset: id(42),
            stream: 1,
        },
        observation: ObservationId::SourceSequence {
            scope: id(42),
            sequence: 1,
        },
        revision: 0,
        effective_at: at(1),
        recorded_at: at(2),
        fresh_until: at(5),
        rate: money(120),
    };
    let inputs = [EvidenceIndex::new(&[], &[rate]).unwrap()];
    let result = run(&[book], &inputs, &[at(1), at(2), at(6)], Knowledge::AsKnown).unwrap();
    assert_eq!(result.points[0].value, Err(Issue::Missing));
    assert_eq!(result.points[1].value, Ok(money(12_000)));
    assert_eq!(result.points[2].value, Err(Issue::Stale));
}

#[test]
#[ignore = "release timeline correction diagnostic"]
fn historical_repair_baseline() {
    use std::{hint::black_box, time::Instant};

    let plain: Vec<_> = (1..=2000)
        .map(|i| {
            entry(
                i,
                i as i64,
                i as i64,
                cash(100, id(50), CashKind::Deposit, None),
            )
        })
        .collect();
    let mut corrected = plain.clone();
    let mut replacement = entry(2001, 1000, 2001, cash(200, id(50), CashKind::Deposit, None));
    replacement.event.action = Action::Replace {
        previous: id(1000),
        fact: cash(200, id(50), CashKind::Deposit, None),
    };
    corrected.push(replacement);
    let cuts: Vec<_> = (1760..=2011).map(at).collect();
    let inputs = [EvidenceIndex::new(&[], &[]).unwrap()];
    for (label, entries, expected) in [
        ("forward", plain, 200_000),
        ("late_replacement", corrected, 200_100),
    ] {
        let books = [journal(1, entries)];
        let mut times = Vec::with_capacity(100);
        let wall = Instant::now();
        for _ in 0..100 {
            let began = Instant::now();
            let result = run(&books, &inputs, &cuts, Knowledge::AsKnown).unwrap();
            assert_eq!(result.points.last().unwrap().value, Ok(money(expected)));
            black_box(result);
            times.push(began.elapsed().as_nanos());
        }
        let seconds = wall.elapsed().as_secs_f64();
        times.sort_unstable();
        println!(
            "ANALYTICS_HISTORY {label} entries={} cuts={} n=100 ops_s={:.0} p50_ns={} p95_ns={} p99_ns={} max_ns={}",
            books[0].entries.len(),
            cuts.len(),
            100.0 / seconds,
            times[49],
            times[94],
            times[98],
            times[99]
        );
    }
}
