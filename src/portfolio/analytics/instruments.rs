use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{DateTime, Datelike, NaiveDate, Utc};
use uuid::Uuid;

use super::{
    Analysis, HistoricalValuation, Issue, MAX_SAMPLES, ReportingCurrency, Sum, YieldRoot, bisect,
    decimal, finite, ratio,
};
use crate::{
    execution::Account,
    market_data::Decimal,
    portfolio::{
        Asset, DayCount, PositionKey,
        amount::{exact, product, sub, sum},
    },
};

#[derive(Clone, Copy, Debug)]
pub struct BondPayment {
    pub date: NaiveDate,
    pub coupon: Decimal,
    pub principal: Decimal,
}

/// Fixed-payment bullet and zero-coupon schedules. Dates and actual payments
/// must have been resolved from verified terms before entering the solver.
pub struct BondSchedule<'a> {
    pub specification: Uuid,
    pub settlement: NaiveDate,
    pub maturity: NaiveDate,
    pub day_count: DayCount,
    pub payments_per_year: u8,
    pub principal: Decimal,
    pub payments: &'a [BondPayment],
}

#[derive(Clone, Copy, Debug)]
pub struct BondRisk {
    pub specification: Uuid,
    pub dirty_price: f64,
    pub yield_to_maturity: YieldRoot,
    pub macaulay_years: f64,
    pub modified_years: f64,
    pub dv01: f64,
    pub convexity: f64,
}

fn year_fraction(start: NaiveDate, end: NaiveDate, day_count: DayCount) -> f64 {
    let actual = (end - start).num_days() as f64;
    match day_count {
        DayCount::Actual360 => actual / 360.0,
        DayCount::Actual365Fixed => actual / 365.0,
        DayCount::ThirtyE360 => {
            let index = |date: NaiveDate| {
                i64::from(date.year()) * 360
                    + i64::from(date.month()) * 30
                    + i64::from(date.day().min(30))
            };
            (index(end) - index(start)) as f64 / 360.0
        }
    }
}

impl BondSchedule<'_> {
    pub fn risk(&self, clean_price: Decimal, accrued: Decimal) -> Analysis<BondRisk> {
        if self.specification.is_nil()
            || self.settlement >= self.maturity
            || !(1..=12).contains(&self.payments_per_year)
            || self.principal.coefficient <= 0
            || self.payments.is_empty()
            || clean_price.coefficient <= 0
            || accrued.coefficient < 0
        {
            return Err(Issue::Invalid);
        }
        if self.payments.len() > 512 {
            return Err(Issue::Limit);
        }
        let scale = clean_price.scale.max(accrued.scale);
        let dirty = decimal(Decimal::new(
            sum(exact(clean_price, scale)?, exact(accrued, scale)?)?,
            scale,
        ))?;
        let frequency = f64::from(self.payments_per_year);
        let mut last = self.settlement;
        let mut rows = Vec::with_capacity(self.payments.len());
        for (i, payment) in self.payments.iter().enumerate() {
            let is_last = i + 1 == self.payments.len();
            if payment.date <= last
                || payment.date > self.maturity
                || payment.coupon.coefficient < 0
                || (!is_last && payment.principal.coefficient != 0)
            {
                return Err(Issue::Incompatible);
            }
            if is_last
                && (payment.date != self.maturity
                    || exact(payment.principal, self.principal.scale)?
                        != self.principal.coefficient)
            {
                return Err(Issue::Conflict);
            }
            let years = year_fraction(self.settlement, payment.date, self.day_count);
            let cash = decimal(payment.coupon)? + decimal(payment.principal)?;
            if years <= 0.0 || cash <= 0.0 {
                return Err(Issue::Invalid);
            }
            rows.push((years * frequency, cash));
            last = payment.date;
        }
        let horizon = rows.last().ok_or(Issue::Insufficient)?.0;
        let root = bisect(-20.0, 20.0, |log| {
            let origin = if log < 0.0 { horizon } else { 0.0 };
            let mut positive = Sum::default();
            for &(periods, cash) in &rows {
                positive.add(cash * (-log * (periods - origin)).exp());
            }
            let pv = positive.value()?;
            let cost = dirty * (log * origin).exp();
            ratio(pv - cost, pv + cost)
        })?;
        let factor = 1.0 + root.annual_rate;
        let log = root.annual_rate.ln_1p();
        let mut mac = Sum::default();
        let mut convex = Sum::default();
        for (periods, cash) in rows {
            let fraction = cash * (-log * periods).exp() / dirty;
            mac.add(periods / frequency * fraction);
            convex.add(periods * (periods + 1.0) * fraction / (frequency * factor).powi(2));
        }
        let macaulay_years = mac.value()?;
        let modified_years = ratio(macaulay_years, factor)?;
        Ok(BondRisk {
            specification: self.specification,
            dirty_price: dirty,
            yield_to_maturity: YieldRoot {
                annual_rate: finite(root.annual_rate * frequency)?,
                ..root
            },
            macaulay_years,
            modified_years,
            dv01: finite(modified_years * dirty * 0.0001)?,
            convexity: convex.value()?,
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct DurationHolding {
    pub dirty_market_value: f64,
    pub modified_years: f64,
}

pub fn portfolio_duration(holdings: &[DurationHolding]) -> Analysis<f64> {
    if holdings.len() > MAX_SAMPLES {
        return Err(Issue::Limit);
    }
    let mut value = Sum::default();
    let mut weighted = Sum::default();
    for holding in holdings {
        if holding.modified_years < 0.0 {
            return Err(Issue::Invalid);
        }
        value.add(finite(holding.dirty_market_value)?);
        weighted.add(finite(holding.dirty_market_value * holding.modified_years)?);
    }
    ratio(weighted.value()?, value.value()?)
}

#[derive(Clone, Copy, Debug)]
pub struct ObservedEncumbrance {
    pub account: Account,
    pub instrument: Uuid,
    pub currency: Uuid,
    pub amount: Decimal,
    pub observed_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    pub evidence: Uuid,
}

#[derive(Debug)]
pub struct FinancingExposure {
    pub cash_report: Option<crate::execution::AccountReport>,
    pub encumbrances: Vec<ObservedEncumbrance>,
}

/// Broker funds and margin, and separately evidenced pledged assets, are
/// disclosures. They are kept outside the additive net-value and exposure totals.
pub fn financing_exposure(
    account: Account,
    report: Option<&crate::execution::AccountReport>,
    collateral: &[ObservedEncumbrance],
    at: DateTime<Utc>,
    known: DateTime<Utc>,
) -> Analysis<FinancingExposure> {
    if collateral.len() > MAX_SAMPLES {
        return Err(Issue::Limit);
    }
    // AccountReport provides observation time but lacks system-recording time.
    // It is usable in current comparisons only when the caller pins that cut.
    if report
        .is_some_and(|report| report.account != account || report.observed_at != at || at > known)
    {
        return Err(Issue::Incompatible);
    }
    let mut identities = HashSet::new();
    for row in collateral {
        if row.account != account
            || row.observed_at > at
            || row.recorded_at > known
            || row.evidence.is_nil()
            || row.instrument.is_nil()
            || row.currency.is_nil()
            || row.amount.coefficient < 0
            || row.amount.scale > 18
        {
            return Err(Issue::Incompatible);
        }
        if !identities.insert((row.evidence, row.instrument)) {
            return Err(Issue::Conflict);
        }
    }
    Ok(FinancingExposure {
        cash_report: report.cloned(),
        encumbrances: collateral.to_vec(),
    })
}

#[derive(Clone, Copy, Debug)]
pub struct Classification {
    pub instrument: Uuid,
    pub edition: Uuid,
    pub source: Uuid,
    pub effective: DateTime<Utc>,
    pub recorded: DateTime<Utc>,
    pub until: Option<DateTime<Utc>>,
    pub sector: Option<Uuid>,
    pub industry: Option<Uuid>,
    pub geography: Option<Uuid>,
    pub counterparty: Option<Uuid>,
    pub maturity: Option<NaiveDate>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ExposureClass {
    Equity,
    Fund,
    Trust,
    FixedIncome,
    Cash,
}

impl From<Asset> for ExposureClass {
    fn from(asset: Asset) -> Self {
        match asset {
            Asset::Equity => Self::Equity,
            Asset::FundNav => Self::Fund,
            Asset::Trust => Self::Trust,
            Asset::Bond => Self::FixedIncome,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ExposureLine {
    pub account: Account,
    pub key: Option<PositionKey>,
    pub class: ExposureClass,
    pub local_currency: Uuid,
    pub classification: Option<Classification>,
    pub economic: i128,
    pub market: Option<i128>,
    pub invested_basis: i128,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ExposureTotal {
    pub economic: i128,
    pub net_market: i128,
    pub gross_market: i128,
    pub long_market: i128,
    pub short_market: i128,
    pub invested_basis: i128,
    pub liabilities: i128,
    pub missing_market: usize,
}

impl ExposureTotal {
    fn add(&mut self, row: ExposureLine) -> Analysis<()> {
        self.economic = sum(self.economic, row.economic)?;
        self.liabilities = sum(self.liabilities, sub(0, row.economic.min(0))?)?;
        self.invested_basis = sum(self.invested_basis, row.invested_basis)?;
        if let Some(signed) = row.market {
            self.net_market = sum(self.net_market, signed)?;
            self.long_market = sum(self.long_market, signed.max(0))?;
            self.short_market = sum(self.short_market, sub(0, signed.min(0))?)?;
            self.gross_market = sum(self.long_market, self.short_market)?;
        } else {
            self.missing_market += 1;
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct Exposure {
    pub currency: ReportingCurrency,
    pub lines: Vec<ExposureLine>,
    pub total: ExposureTotal,
    /// Difference between bucket-level valuation rounding and per-line conversion.
    pub conversion_rounding: i128,
    pub by_class: BTreeMap<ExposureClass, ExposureTotal>,
    pub by_instrument: BTreeMap<Option<Uuid>, ExposureTotal>,
    pub by_currency: BTreeMap<Uuid, ExposureTotal>,
    pub by_sector: BTreeMap<Option<Uuid>, ExposureTotal>,
    pub by_industry: BTreeMap<Option<Uuid>, ExposureTotal>,
    pub by_geography: BTreeMap<Option<Uuid>, ExposureTotal>,
    pub by_counterparty: BTreeMap<Option<Uuid>, ExposureTotal>,
    pub by_maturity: BTreeMap<Option<NaiveDate>, ExposureTotal>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MarketExposure {
    pub long: i128,
    pub short_magnitude: i128,
    pub unpriced_positions: usize,
}

impl MarketExposure {
    pub fn gross(self) -> Analysis<i128> {
        Ok(sum(self.long, self.short_magnitude)?)
    }

    pub fn net(self) -> Analysis<i128> {
        Ok(sub(self.long, self.short_magnitude)?)
    }
}

/// A single trusted scope or consolidated snapshot revision. Update inputs
/// have already been normalized and FX-converted by the valuation owner.
#[derive(Default)]
pub struct ExposureCache {
    rows: HashMap<(Uuid, PositionKey), Option<i128>>,
    total: MarketExposure,
}

impl ExposureCache {
    pub fn update(
        &mut self,
        account: Uuid,
        key: PositionKey,
        contribution: Option<i128>,
    ) -> Analysis<()> {
        if !self.rows.contains_key(&(account, key)) && self.rows.len() >= MAX_SAMPLES * 4 {
            return Err(Issue::Limit);
        }
        self.replace(account, key, Some(contribution))
    }

    pub fn remove(&mut self, account: Uuid, key: PositionKey) -> Analysis<()> {
        self.replace(account, key, None)
    }

    fn replace(
        &mut self,
        account: Uuid,
        key: PositionKey,
        contribution: Option<Option<i128>>,
    ) -> Analysis<()> {
        let identity = (account, key);
        let mut next = self.total;
        for (value, direction) in [
            (self.rows.get(&identity).copied(), -1_i128),
            (contribution, 1),
        ] {
            match value {
                Some(Some(amount)) if amount >= 0 => {
                    next.long = sum(next.long, direction * amount)?
                }
                Some(Some(amount)) => {
                    let magnitude = amount.checked_abs().ok_or(Issue::Overflow)?;
                    next.short_magnitude = sum(next.short_magnitude, direction * magnitude)?;
                }
                Some(None) if direction < 0 => next.unpriced_positions -= 1,
                Some(None) => next.unpriced_positions += 1,
                None => (),
            }
        }
        if let Some(contribution) = contribution {
            self.rows.insert(identity, contribution);
        } else {
            self.rows.remove(&identity);
        }
        self.total = next;
        Ok(())
    }

    pub fn total(&self) -> MarketExposure {
        self.total
    }
}

pub fn exposures(snapshot: &HistoricalValuation, classes: &[Classification]) -> Analysis<Exposure> {
    let point = snapshot.points.last().ok_or(Issue::Missing)?;
    let economic = exact(point.value?, snapshot.currency.scale)?;
    if classes.len() > MAX_SAMPLES * 4 {
        return Err(Issue::Limit);
    }
    let mut chosen = HashMap::<Uuid, Classification>::new();
    for &row in classes {
        if row.source.is_nil() || row.edition.is_nil() {
            return Err(Issue::Invalid);
        }
        if row.effective > point.effective
            || row.recorded > point.known
            || row.until.is_some_and(|end| end <= point.effective)
        {
            continue;
        }
        if let Some(prior) = chosen.get(&row.instrument) {
            if (prior.effective, prior.recorded) == (row.effective, row.recorded) {
                return Err(Issue::Conflict);
            }
            if (prior.effective, prior.recorded) > (row.effective, row.recorded) {
                continue;
            }
        }
        chosen.insert(row.instrument, row);
    }
    let currency = snapshot.currency;
    let mut lines = Vec::new();
    for book in &snapshot.final_accounts {
        let convert = |amount: i128, scale: u8, from: Uuid| -> Analysis<i128> {
            let value = Decimal::new(amount, scale);
            if from == currency.id {
                Ok(exact(value, currency.scale)?)
            } else if amount == 0 {
                Ok(0)
            } else {
                let fx = book.conversion.get(&from).ok_or(Issue::Missing)?;
                Ok(product(&[value, fx.rate], currency.scale)?)
            }
        };
        for (&key, (_, value)) in &book.positions {
            let position = &book.accounting.positions[&key];
            let class = ExposureClass::from(position.terms.asset);
            let from = position.terms.currency;
            let get = |amount| convert(amount, position.terms.money_scale, from);
            let economic = get(value.value)?;
            lines.push(ExposureLine {
                account: book.scope.account,
                key: Some(key),
                local_currency: from,
                class,
                classification: chosen.get(&key.instrument).copied(),
                economic,
                market: Some(economic),
                invested_basis: get(position.net_basis()?)?,
            });
        }
        for (&from, cash) in &book.accounting.cash {
            let economic = convert(cash.balance, cash.scale, from)?;
            lines.push(ExposureLine {
                account: book.scope.account,
                key: None,
                local_currency: from,
                class: ExposureClass::Cash,
                classification: None,
                economic,
                market: Some(0),
                invested_basis: 0,
            });
        }
    }
    let mut result = Exposure {
        currency,
        lines,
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
    };
    for &row in &result.lines {
        result.total.add(row)?;
        result.by_class.entry(row.class).or_default().add(row)?;
        result
            .by_instrument
            .entry(row.key.map(|k| k.instrument))
            .or_default()
            .add(row)?;
        result
            .by_currency
            .entry(row.local_currency)
            .or_default()
            .add(row)?;
        result
            .by_sector
            .entry(row.classification.and_then(|x| x.sector))
            .or_default()
            .add(row)?;
        result
            .by_industry
            .entry(row.classification.and_then(|x| x.industry))
            .or_default()
            .add(row)?;
        result
            .by_geography
            .entry(row.classification.and_then(|x| x.geography))
            .or_default()
            .add(row)?;
        result
            .by_counterparty
            .entry(row.classification.and_then(|x| x.counterparty))
            .or_default()
            .add(row)?;
        if row.class == ExposureClass::FixedIncome {
            result
                .by_maturity
                .entry(row.classification.and_then(|x| x.maturity))
                .or_default()
                .add(row)?;
        }
    }
    result.conversion_rounding = sub(economic, result.total.economic)?;
    Ok(result)
}

#[derive(Debug)]
pub struct Concentration<K> {
    pub top: Vec<(K, f64)>,
    pub top_share: f64,
    pub hhi: f64,
    pub effective_count: f64,
}

/// Concentration uses absolute exposure. For mixed long/short allocations,
/// pass each bucket's gross exposure so offsetting shorts stay visible.
pub fn concentration<K: Copy + Ord>(
    exposure: &BTreeMap<K, i128>,
    top: usize,
) -> Analysis<Concentration<K>> {
    if exposure.len() > MAX_SAMPLES * 4 {
        return Err(Issue::Limit);
    }
    let mut ordered: Vec<_> = exposure
        .iter()
        .filter(|&(_, v)| *v != 0)
        .map(|(&key, value)| (key, value.unsigned_abs()))
        .collect();
    ordered.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let mut size = Sum::default();
    for &(_, amount) in &ordered {
        size.add(amount as f64);
    }
    let size = size.value()?;
    if size == 0.0 {
        return Err(Issue::Undefined);
    }
    let mut hhi = Sum::default();
    for &(_, value) in &ordered {
        hhi.add((value as f64 / size).powi(2));
    }
    let hhi = hhi.value()?;
    let top: Vec<_> = ordered
        .into_iter()
        .take(top)
        .map(|(key, value)| (key, value as f64 / size))
        .collect();
    Ok(Concentration {
        top_share: top.iter().map(|(_, value)| value).sum(),
        top,
        hhi,
        effective_count: ratio(1.0, hhi)?,
    })
}

#[derive(Clone, Copy, Debug)]
pub enum ShockTarget {
    Instrument(Uuid),
    Sector(Uuid),
    Class(ExposureClass),
    Currency(Uuid),
}

#[derive(Clone, Copy, Debug)]
pub struct Shock {
    pub target: ShockTarget,
    pub change: f64,
}

pub struct Scenario<'a> {
    pub shocks: &'a [Shock],
    pub rate_shift: f64,
    /// Modified duration and convexity for each supported bond exposure.
    pub bond_risk: &'a HashMap<Uuid, (f64, f64)>,
    /// Hypothetical scale of each current holding. Zero represents removal.
    pub allocation: &'a HashMap<Uuid, f64>,
}

#[derive(Debug)]
pub struct ScenarioResult {
    pub economic_before: f64,
    pub economic_after_supported: f64,
    pub market_change_supported: f64,
    pub allocation_change: f64,
    pub gross_market: f64,
    pub net_market: f64,
    pub instrument_concentration: Analysis<f64>,
    pub unsupported_lines: usize,
}

pub fn scenario(exposure: &Exposure, scenario: Scenario<'_>) -> Analysis<ScenarioResult> {
    if scenario.shocks.len() > 64 {
        return Err(Issue::Limit);
    }
    if !scenario.rate_shift.is_finite()
        || scenario
            .shocks
            .iter()
            .any(|x| !x.change.is_finite() || x.change < -1.0)
    {
        return Err(Issue::Invalid);
    }
    if scenario.rate_shift.abs() > 0.1 {
        return Err(Issue::OutsideDomain);
    }
    let scale = 10_f64.powi(i32::from(exposure.currency.scale));
    let (mut before, mut after, mut allocation, mut long, mut short) = (
        Sum::default(),
        Sum::default(),
        Sum::default(),
        Sum::default(),
        Sum::default(),
    );
    let mut unsupported_lines = 0;
    let mut groups = BTreeMap::<Uuid, Sum>::new();
    for row in &exposure.lines {
        let id = row.key.map(|key| key.instrument);
        let weights = id
            .and_then(|id| scenario.allocation.get(&id).copied())
            .unwrap_or(1.0);
        if weights < 0.0 {
            return Err(Issue::Invalid);
        }
        finite(weights)?;
        let mut price = 1.0;
        let mut fx = 1.0;
        for shock in scenario.shocks {
            match shock.target {
                ShockTarget::Instrument(target) if id == Some(target) => {
                    price *= 1.0 + shock.change
                }
                ShockTarget::Sector(target)
                    if row.classification.and_then(|x| x.sector) == Some(target) =>
                {
                    price *= 1.0 + shock.change
                }
                ShockTarget::Class(class) if class == row.class => price *= 1.0 + shock.change,
                ShockTarget::Currency(currency) if row.local_currency == currency => {
                    fx *= 1.0 + shock.change
                }
                _ => (),
            }
        }
        let local = row.economic as f64 / scale;
        before.add(local);
        allocation.add(local * (weights - 1.0));
        let market = row.market.unwrap_or_default() as f64 / scale;
        let mut unsupported = row.market.is_none() && weights != 0.0;
        if row.class == ExposureClass::FixedIncome && scenario.rate_shift != 0.0 {
            if let Some(&(duration, convexity)) = id.and_then(|id| scenario.bond_risk.get(&id)) {
                if duration < 0.0 || convexity < 0.0 {
                    return Err(Issue::Invalid);
                }
                price *= 1.0 - duration * scenario.rate_shift
                    + 0.5 * convexity * scenario.rate_shift.powi(2);
            } else {
                unsupported = true
            }
        }
        if price < 0.0 {
            return Err(Issue::OutsideDomain);
        }
        let value = if row.class == ExposureClass::Cash {
            local
        } else {
            local * price
        };
        if unsupported {
            unsupported_lines += 1;
        }
        after.add(finite(value * fx * weights)?);
        let market = finite(market * price * fx * weights)?;
        long.add(market.max(0.0));
        short.add(-market.min(0.0));
        if let Some(id) = id {
            groups.entry(id).or_default().add(market.abs());
        }
    }
    let economic_before = before.value()?;
    let economic_after_supported = after.value()?;
    let allocation_change = allocation.value()?;
    let gross_market = finite(long.value()? + short.value()?)?;
    let instrument_concentration = (|| {
        if gross_market == 0.0 {
            return Err(Issue::Undefined);
        }
        let mut hhi = Sum::default();
        for amount in groups.into_values() {
            hhi.add((amount.value()? / gross_market).powi(2));
        }
        hhi.value()
    })();
    Ok(ScenarioResult {
        economic_before,
        economic_after_supported,
        market_change_supported: finite(
            economic_after_supported - economic_before - allocation_change,
        )?,
        allocation_change,
        gross_market,
        net_market: finite(long.value()? - short.value()?)?,
        instrument_concentration,
        unsupported_lines,
    })
}
