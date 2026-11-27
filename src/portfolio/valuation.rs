use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Accounting, Asset, Cash, Fault, Position, PositionKey, Result, amount::*};
use crate::{
    history::ObservationId,
    market_data::{Decimal, Source},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarkKind {
    Trade,
    Nav,
    DirtyBond,
    CleanBond { accrued_per_quote_unit: Decimal },
    Settlement,
    Premium,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Mark {
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub currency: Uuid,
    pub specification: Uuid,
    pub source: Source,
    pub observation: ObservationId,
    pub revision: u32,
    pub effective_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    pub fresh_until: DateTime<Utc>,
    pub kind: MarkKind,
    pub price: Decimal,
}

impl Mark {
    /// Caller supplies a raw trade from an authorized history read and its journal recording time.
    /// Restated amendments and source gaps are resolved by the historical input policy first.
    pub fn from_historical_trade(
        series: crate::analytics::SeriesKey,
        currency: Uuid,
        observed: &crate::history::StoredObservation,
        recorded_at: DateTime<Utc>,
        fresh_until: DateTime<Utc>,
    ) -> Result<Self> {
        use crate::history::{Payload, StoredObservation};
        if series.method != crate::analytics::Method::Trades
            || currency.is_nil()
            || series.price_scale > 18
        {
            return Err(Fault::Unsupported);
        }
        let (observation, effective_at, price) = match observed {
            StoredObservation::Trade(trade) => (trade.id, trade.exchange, trade.price),
            StoredObservation::Normalized(record) => {
                let Payload::Trade { price, .. } = record.payload else {
                    return Err(Fault::Unsupported);
                };
                if record.evidence.currency != Some(currency)
                    || record.precision.price_scale != series.price_scale
                {
                    return Err(Fault::Scope);
                }
                (record.id, record.effective, price)
            }
        };
        if fresh_until < effective_at {
            return Err(Fault::Invalid);
        }
        Ok(Self {
            instrument: series.instrument,
            listing: series.listing,
            currency,
            specification: series.specification,
            source: series.source,
            observation,
            revision: 0,
            effective_at,
            recorded_at,
            fresh_until,
            kind: MarkKind::Trade,
            price: Decimal::new(i128::from(price), series.price_scale),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FxMark {
    pub from: Uuid,
    pub to: Uuid,
    pub source: Source,
    pub observation: ObservationId,
    pub revision: u32,
    pub effective_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    pub fresh_until: DateTime<Utc>,
    pub rate: Decimal,
}

/// Difference between two sourced rates applied to the same local amount.
/// The caller pins both observations to the selected as-known reporting horizon.
pub fn currency_translation(
    amount: Decimal,
    reporting_scale: u8,
    prior: FxMark,
    current: FxMark,
) -> Result<Decimal> {
    if (prior.from, prior.to, prior.source) != (current.from, current.to, current.source)
        || prior.from == prior.to
        || prior.from.is_nil()
        || prior.to.is_nil()
        || prior.effective_at > current.effective_at
        || prior.recorded_at > current.recorded_at
        || prior.rate.coefficient <= 0
        || current.rate.coefficient <= 0
    {
        return Err(Fault::Invalid);
    }
    let old = product(&[amount, prior.rate], reporting_scale)?;
    let new = product(&[amount, current.rate], reporting_scale)?;
    Ok(Decimal::new(sub(new, old)?, reporting_scale))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Availability<T> {
    Available(T),
    Missing,
    Stale,
    Incomplete,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Valuation {
    pub value: i128,
    pub gross_unrealized: i128,
    pub net_unrealized: Option<i128>,
    pub notional: i128,
}

fn observable(
    effective: DateTime<Utc>,
    recorded: DateTime<Utc>,
    fresh: DateTime<Utc>,
    at: DateTime<Utc>,
    known: DateTime<Utc>,
) -> Result<()> {
    if recorded > known || effective > at || fresh < effective {
        Err(Fault::Invalid)
    } else {
        Ok(())
    }
}

pub fn value_position(key: PositionKey, position: &Position, mark: Mark) -> Result<Valuation> {
    let terms = position.terms;
    if (
        key.instrument,
        key.listing,
        terms.currency,
        terms.specification,
    ) != (
        mark.instrument,
        mark.listing,
        mark.currency,
        mark.specification,
    ) || (mark.price.coefficient < 0 && terms.asset != Asset::Future)
    {
        return Err(Fault::Scope);
    }
    let price = match (terms.asset, mark.kind) {
        (Asset::Equity | Asset::Trust, MarkKind::Trade)
        | (Asset::FundNav, MarkKind::Nav)
        | (Asset::Bond, MarkKind::DirtyBond)
        | (Asset::Future, MarkKind::Settlement)
        | (Asset::Option, MarkKind::Premium) => mark.price,
        (
            Asset::Bond,
            MarkKind::CleanBond {
                accrued_per_quote_unit,
            },
        ) => {
            if accrued_per_quote_unit.coefficient < 0 {
                return Err(Fault::Invalid);
            }
            let scale = mark.price.scale.max(accrued_per_quote_unit.scale);
            Decimal::new(
                sum(
                    exact(mark.price, scale)?,
                    exact(accrued_per_quote_unit, scale)?,
                )?,
                scale,
            )
        }
        _ => return Err(Fault::Unsupported),
    };
    let signed = terms.value(position.units, price)?;
    let basis = if position.units < 0 {
        sub(0, position.gross_basis)?
    } else {
        position.gross_basis
    };
    let pnl = sub(signed, basis)?;
    Ok(Valuation {
        value: if terms.asset == Asset::Future {
            sum(pnl, position.unsettled)?
        } else {
            signed
        },
        gross_unrealized: pnl,
        net_unrealized: if position.charges_known {
            Some(sub(pnl, position.open_charges)?)
        } else {
            None
        },
        notional: signed,
    })
}

#[derive(Default)]
struct Currency {
    scale: u8,
    cash: i128,
    position_values: i128,
    missing: usize,
    unpriced_charges: usize,
    fx: Option<FxMark>,
}

struct Held {
    position: Position,
    mark: Option<Mark>,
    cached: Option<Valuation>,
}

/// Single-scope cache. The caller supplies approved marks and observes the corresponding
/// accounting checkpoint. Currency conversion rounds one total per source currency.
pub struct ValuationBook {
    currency: Uuid,
    scale: u8,
    incomplete: bool,
    positions: HashMap<PositionKey, Held>,
    by_instrument: HashMap<Uuid, Vec<PositionKey>>,
    currencies: BTreeMap<Uuid, Currency>,
    expiries: BTreeMap<DateTime<Utc>, usize>,
    latest_effective: Option<DateTime<Utc>>,
    latest_recorded: Option<DateTime<Utc>>,
}

impl ValuationBook {
    pub fn new(accounting: &Accounting, currency: Uuid, scale: u8) -> Result<Self> {
        if currency.is_nil() || scale > 18 {
            return Err(Fault::Invalid);
        }
        let mut book = Self {
            currency,
            scale,
            incomplete: false,
            positions: HashMap::new(),
            by_instrument: HashMap::new(),
            currencies: BTreeMap::new(),
            expiries: BTreeMap::new(),
            latest_effective: None,
            latest_recorded: None,
        };
        book.sync_completeness(accounting.unsupported_events);
        for (currency, cash) in &accounting.cash {
            book.sync_cash(*currency, cash)?;
        }
        for (key, position) in &accounting.positions {
            book.sync_position(*key, position.clone())?;
        }
        Ok(book)
    }

    pub fn sync_completeness(&mut self, unsupported: u64) {
        self.incomplete = unsupported != 0;
    }

    fn currency(&mut self, id: Uuid, scale: u8) -> Result<&mut Currency> {
        let currency = self.currencies.entry(id).or_insert_with(|| Currency {
            scale,
            ..Currency::default()
        });
        if currency.scale != scale {
            return Err(Fault::Conflict);
        }
        Ok(currency)
    }

    pub fn sync_cash(&mut self, id: Uuid, cash: &Cash) -> Result<()> {
        self.currency(id, cash.scale)?.cash = cash.balance;
        Ok(())
    }

    pub fn keys_for(&self, instrument: Uuid) -> &[PositionKey] {
        self.by_instrument
            .get(&instrument)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    pub fn sync_position(&mut self, key: PositionKey, position: Position) -> Result<()> {
        let terms = position.terms;
        let prior = self.positions.get(&key);
        if prior.is_some_and(|old| old.position.terms.currency != terms.currency) {
            return Err(Fault::Conflict);
        }
        let mark = prior
            .and_then(|old| old.mark)
            .filter(|mark| mark.specification == terms.specification);
        let cached = if position.units == 0 {
            Some(Valuation {
                value: position.unsettled,
                gross_unrealized: 0,
                net_unrealized: Some(0),
                notional: 0,
            })
        } else {
            mark.map(|mark| value_position(key, &position, mark))
                .transpose()?
        };
        let old_value = prior
            .and_then(|old| old.cached)
            .map_or(0, |value| value.value);
        let old_missing = usize::from(prior.is_some_and(|old| old.cached.is_none()));
        let old_unpriced = usize::from(prior.is_some_and(|old| !old.position.charges_known));
        let old_expiry = prior
            .filter(|old| old.position.units != 0)
            .and_then(|old| old.mark)
            .map(|mark| mark.fresh_until);
        let added = prior.is_none();
        let bucket = self.currency(terms.currency, terms.money_scale)?;
        bucket.position_values = sum(
            sub(bucket.position_values, old_value)?,
            cached.map_or(0, |value| value.value),
        )?;
        bucket.missing = bucket.missing - old_missing + usize::from(cached.is_none());
        bucket.unpriced_charges =
            bucket.unpriced_charges - old_unpriced + usize::from(!position.charges_known);
        self.expiry(
            old_expiry,
            if position.units != 0 {
                mark.map(|value| value.fresh_until)
            } else {
                None
            },
        );
        if added {
            self.by_instrument
                .entry(key.instrument)
                .or_default()
                .push(key);
        }
        self.positions.insert(
            key,
            Held {
                position,
                mark,
                cached,
            },
        );
        Ok(())
    }

    fn expiry(&mut self, old: Option<DateTime<Utc>>, new: Option<DateTime<Utc>>) {
        if old == new {
            return;
        }
        if let Some(old) = old {
            let count = self.expiries.get_mut(&old).expect("cached mark is indexed");
            *count -= 1;
            if *count == 0 {
                self.expiries.remove(&old);
            }
        }
        if let Some(new) = new {
            *self.expiries.entry(new).or_default() += 1;
        }
    }

    pub fn mark(
        &mut self,
        key: PositionKey,
        mark: Mark,
        at: DateTime<Utc>,
        known: DateTime<Utc>,
    ) -> Result<bool> {
        let Some(held) = self.positions.get_mut(&key) else {
            return Ok(false);
        };
        if held.position.units == 0 {
            return Ok(false);
        }
        observable(
            mark.effective_at,
            mark.recorded_at,
            mark.fresh_until,
            at,
            known,
        )?;
        if let Some(old) = held.mark {
            if old == mark {
                return Ok(false);
            }
            if old.source != mark.source
                || old.recorded_at > mark.recorded_at
                || (old.observation == mark.observation
                    && (mark.revision <= old.revision || old.effective_at != mark.effective_at))
                || (old.observation != mark.observation && mark.effective_at <= old.effective_at)
            {
                return Err(Fault::Conflict);
            }
        }
        let value = value_position(key, &held.position, mark)?;
        let bucket = self
            .currencies
            .get_mut(&held.position.terms.currency)
            .ok_or(Fault::Corrupt)?;
        bucket.position_values = sum(
            sub(
                bucket.position_values,
                held.cached.map_or(0, |value| value.value),
            )?,
            value.value,
        )?;
        bucket.missing -= usize::from(held.cached.is_none());
        let old = held.mark.replace(mark).map(|value| value.fresh_until);
        held.cached = Some(value);
        self.expiry(old, Some(mark.fresh_until));
        self.latest_effective = self.latest_effective.max(Some(mark.effective_at));
        self.latest_recorded = self.latest_recorded.max(Some(mark.recorded_at));
        Ok(true)
    }

    pub fn fx(&mut self, mark: FxMark, at: DateTime<Utc>, known: DateTime<Utc>) -> Result<bool> {
        if mark.from == mark.to
            || mark.to != self.currency
            || mark.rate.coefficient <= 0
            || mark.rate.scale > 18
        {
            return Err(Fault::Invalid);
        }
        let Some(bucket) = self.currencies.get_mut(&mark.from) else {
            return Ok(false);
        };
        observable(
            mark.effective_at,
            mark.recorded_at,
            mark.fresh_until,
            at,
            known,
        )?;
        if let Some(old) = bucket.fx {
            if old == mark {
                return Ok(false);
            }
            if old.source != mark.source
                || old.recorded_at > mark.recorded_at
                || (old.observation == mark.observation
                    && (mark.revision <= old.revision || old.effective_at != mark.effective_at))
                || (old.observation != mark.observation && mark.effective_at <= old.effective_at)
            {
                return Err(Fault::Conflict);
            }
        }
        bucket.fx = Some(mark);
        self.latest_effective = self.latest_effective.max(Some(mark.effective_at));
        self.latest_recorded = self.latest_recorded.max(Some(mark.recorded_at));
        Ok(true)
    }

    pub fn position(
        &self,
        key: PositionKey,
        at: DateTime<Utc>,
        known: DateTime<Utc>,
    ) -> Availability<Valuation> {
        let Some(held) = self.positions.get(&key) else {
            return Availability::Missing;
        };
        match held.cached {
            None => Availability::Missing,
            Some(_)
                if held.position.units != 0
                    && held
                        .mark
                        .is_some_and(|mark| at < mark.effective_at || known < mark.recorded_at) =>
            {
                Availability::Missing
            }
            Some(_)
                if held.position.units != 0
                    && held.mark.is_some_and(|mark| at > mark.fresh_until) =>
            {
                Availability::Stale
            }
            Some(value) => Availability::Available(value),
        }
    }

    pub fn total(&self, at: DateTime<Utc>, known: DateTime<Utc>) -> Result<Availability<Decimal>> {
        if self.latest_effective.is_some_and(|latest| at < latest)
            || self.latest_recorded.is_some_and(|latest| known < latest)
        {
            return Ok(Availability::Missing);
        }
        if self.incomplete
            || self
                .currencies
                .values()
                .any(|currency| currency.unpriced_charges != 0)
        {
            return Ok(Availability::Incomplete);
        }
        if self
            .currencies
            .values()
            .any(|currency| currency.missing != 0)
        {
            return Ok(Availability::Missing);
        }
        if self
            .expiries
            .first_key_value()
            .is_some_and(|(until, _)| at > *until)
        {
            return Ok(Availability::Stale);
        }
        let mut total = 0;
        for (&id, bucket) in &self.currencies {
            let value = sum(bucket.cash, bucket.position_values)?;
            if value == 0 {
                continue;
            }
            let value = Decimal::new(value, bucket.scale);
            let converted = if id == self.currency {
                exact(value, self.scale)?
            } else {
                let Some(fx) = bucket.fx else {
                    return Ok(Availability::Missing);
                };
                if at > fx.fresh_until {
                    return Ok(Availability::Stale);
                }
                product(&[value, fx.rate], self.scale)?
            };
            total = sum(total, converted)?;
        }
        Ok(Availability::Available(Decimal::new(total, self.scale)))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BrokerFinding {
    pub account: crate::execution::Account,
    pub provider: Uuid,
    pub observed_at: DateTime<Utc>,
    pub key: PositionKey,
    #[serde(default)]
    pub kind: FindingKind,
    pub accounting: Option<Decimal>,
    pub broker: Option<Decimal>,
    pub resolution: Reconciliation,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingKind {
    #[default]
    Position,
    Holding,
}

impl FindingKind {
    pub(crate) fn code(self) -> i16 {
        match self {
            Self::Position => 0,
            Self::Holding => 1,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reconciliation {
    Matched,
    MissingCoverage,
    MissingAccounting,
    Ambiguous,
    Discrepancy,
}

pub fn reconcile_position(
    account: crate::execution::Account,
    key: PositionKey,
    position: Option<&Position>,
    report: &crate::execution::AccountReport,
) -> Result<BrokerFinding> {
    reconcile_quantity(account, key, position, report, FindingKind::Position)
}

pub fn reconcile_holding(
    account: crate::execution::Account,
    key: PositionKey,
    position: Option<&Position>,
    report: &crate::execution::AccountReport,
) -> Result<BrokerFinding> {
    reconcile_quantity(account, key, position, report, FindingKind::Holding)
}

fn reconcile_quantity(
    account: crate::execution::Account,
    key: PositionKey,
    position: Option<&Position>,
    report: &crate::execution::AccountReport,
    kind: FindingKind,
) -> Result<BrokerFinding> {
    if account != report.account {
        return Err(Fault::Scope);
    }
    if key.listing.is_none()
        || (kind == FindingKind::Holding
            && key.book != PositionKey::book(crate::execution::Product::Delivery))
    {
        return Err(Fault::Invalid);
    }
    let positions = report
        .positions
        .iter()
        .filter(|row| {
            Some(row.listing) == key.listing && PositionKey::book(row.product) == key.book
        })
        .map(|row| (row.currency, row.quantity));
    let holdings = report
        .holdings
        .iter()
        .filter(|row| Some(row.listing) == key.listing)
        .map(|row| (row.currency, row.quantity));
    let mut rows = positions
        .filter(|_| kind == FindingKind::Position)
        .chain(holdings.filter(|_| kind == FindingKind::Holding));
    let first = rows.next();
    let broker = first.map(|(_, quantity)| quantity);
    let derived = position.map(|row| Decimal::new(row.units, row.terms.quantity_scale));
    let resolution = if rows.next().is_some() {
        Reconciliation::Ambiguous
    } else {
        match (position, first) {
            (Some(ours), Some((currency, quantity)))
                if ours.terms.currency == currency
                    && exact(quantity, ours.terms.quantity_scale)
                        .is_ok_and(|units| units == ours.units) =>
            {
                Reconciliation::Matched
            }
            (Some(_), Some(_)) => Reconciliation::Discrepancy,
            (_, None) => Reconciliation::MissingCoverage,
            (None, Some(_)) => Reconciliation::MissingAccounting,
        }
    };
    Ok(BrokerFinding {
        account,
        provider: report.provider,
        observed_at: report.observed_at,
        key,
        kind,
        accounting: derived,
        broker,
        resolution,
    })
}
