use std::collections::BTreeMap;

use uuid::Uuid;

use super::{Analysis, Issue, MAX_SAMPLES, NUMERIC_TOLERANCE, Period, Sum, finite};
use crate::{
    market_data::Decimal,
    portfolio::{
        FxMark,
        amount::{exact, product, sub, sum},
    },
};

/// Signed reporting-currency minor units. Realized and unrealized components
/// are gross of the separate income and cost lines.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PnlComponents {
    pub realized: i128,
    pub unrealized_change: i128,
    pub income: i128,
    pub costs: i128,
    pub fx: i128,
}

impl PnlComponents {
    fn checked_add(self, other: Self) -> Analysis<Self> {
        Ok(Self {
            realized: sum(self.realized, other.realized)?,
            unrealized_change: sum(self.unrealized_change, other.unrealized_change)?,
            income: sum(self.income, other.income)?,
            costs: sum(self.costs, other.costs)?,
            fx: sum(self.fx, other.fx)?,
        })
    }

    pub fn net(self) -> Analysis<i128> {
        Ok(sum(
            sum(sum(self.realized, self.unrealized_change)?, self.income)?,
            sum(sub(0, self.costs)?, self.fx)?,
        )?)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PnlContribution {
    pub instrument: Option<Uuid>,
    pub asset_class: Option<Uuid>,
    pub sector: Option<Uuid>,
    pub amounts: PnlComponents,
}

#[derive(Debug)]
pub struct PnlAttribution {
    pub total: PnlComponents,
    pub instrument: BTreeMap<Option<Uuid>, PnlComponents>,
    pub asset_class: BTreeMap<Option<Uuid>, PnlComponents>,
    pub sector: BTreeMap<Option<Uuid>, PnlComponents>,
}

/// Gross, local, income and costs must be mapped to disjoint evidence by the
/// caller. An explicit cash/unclassified row accounts for noninstrument P&L.
pub fn pnl_attribution(
    rows: &[PnlContribution],
    independently_observed_profit: i128,
) -> Analysis<PnlAttribution> {
    if rows.len() > MAX_SAMPLES {
        return Err(Issue::Limit);
    }
    if rows.is_empty() {
        return Err(Issue::Insufficient);
    }
    let mut result = PnlAttribution {
        total: PnlComponents::default(),
        instrument: BTreeMap::new(),
        asset_class: BTreeMap::new(),
        sector: BTreeMap::new(),
    };
    for row in rows {
        result.total = result.total.checked_add(row.amounts)?;
        for (buckets, key) in [
            (&mut result.instrument, row.instrument),
            (&mut result.asset_class, row.asset_class),
            (&mut result.sector, row.sector),
        ] {
            let entry = buckets.entry(key).or_default();
            *entry = entry.checked_add(row.amounts)?;
        }
    }
    if result.total.net()? != independently_observed_profit {
        return Err(Issue::Conflict);
    }
    Ok(result)
}

#[derive(Clone, Copy, Debug)]
pub struct FxContribution {
    pub local_at_opening_fx: Decimal,
    pub fx_on_closing_value: Decimal,
    pub total_reporting_change: Decimal,
}

/// Two-snapshot, no-flow translation. The interaction belongs to FX.
/// Between actual flows, convert each leg independently at its own cutoff.
pub fn fx_contribution(
    opening: Decimal,
    closing: Decimal,
    prior: FxMark,
    current: FxMark,
    scale: u8,
) -> Analysis<FxContribution> {
    if prior.from == prior.to
        || (prior.from, prior.to, prior.source) != (current.from, current.to, current.source)
        || prior.effective_at > current.effective_at
        || prior.rate.coefficient <= 0
        || current.rate.coefficient <= 0
    {
        return Err(Issue::Incompatible);
    }
    let begin = product(&[opening, prior.rate], scale)?;
    let close_at_open = product(&[closing, prior.rate], scale)?;
    let end = product(&[closing, current.rate], scale)?;
    Ok(FxContribution {
        local_at_opening_fx: Decimal::new(sub(close_at_open, begin)?, scale),
        fx_on_closing_value: Decimal::new(sub(end, close_at_open)?, scale),
        total_reporting_change: Decimal::new(
            exact(Decimal::new(sub(end, begin)?, scale), scale)?,
            scale,
        ),
    })
}

#[derive(Clone, Copy, Debug)]
pub struct AttributionBucket {
    pub group: Uuid,
    pub portfolio_weight: f64,
    pub benchmark_weight: f64,
    pub portfolio_return: f64,
    pub benchmark_return: f64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Effects {
    pub allocation: f64,
    pub selection: f64,
    pub interaction: f64,
}

impl Effects {
    pub fn total(self) -> f64 {
        self.allocation + self.selection + self.interaction
    }
}

#[derive(Debug)]
pub struct BrinsonPeriod {
    pub period: Period,
    pub benchmark: Uuid,
    pub portfolio_return: f64,
    pub benchmark_return: f64,
    pub groups: BTreeMap<Uuid, Effects>,
}

/// BHB arithmetic attribution using beginning weights. Inputs share one total
/// return convention, reporting currency, calendar interval and classification edition.
pub fn brinson_bhb(
    period: Period,
    benchmark: Uuid,
    returns: [f64; 2],
    buckets: &[AttributionBucket],
) -> Analysis<BrinsonPeriod> {
    period.seconds()?;
    if buckets.is_empty() || benchmark.is_nil() {
        return Err(Issue::Invalid);
    }
    if buckets.len() > MAX_SAMPLES {
        return Err(Issue::Limit);
    }
    if returns.iter().any(|x| !x.is_finite() || *x < -1.0) {
        return Err(Issue::Invalid);
    }
    let mut weights = [Sum::default(); 2];
    let mut totals = [Sum::default(); 2];
    let mut groups = BTreeMap::new();
    for bucket in buckets {
        let wp = finite(bucket.portfolio_weight)?;
        let wb = finite(bucket.benchmark_weight)?;
        let rp = finite(bucket.portfolio_return)?;
        let rb = finite(bucket.benchmark_return)?;
        if bucket.group.is_nil() || wb < 0.0 || rb < -1.0 || rp < -1.0 {
            return Err(Issue::Invalid);
        }
        weights[0].add(wp);
        weights[1].add(wb);
        totals[0].add(wp * rp);
        totals[1].add(wb * rb);
        let effects = Effects {
            allocation: finite((wp - wb) * rb)?,
            selection: finite(wb * (rp - rb))?,
            interaction: finite((wp - wb) * (rp - rb))?,
        };
        if groups.insert(bucket.group, effects).is_some() {
            return Err(Issue::Conflict);
        }
    }
    for i in 0..2 {
        if (weights[i].value()? - 1.0).abs() > NUMERIC_TOLERANCE
            || (totals[i].value()? - returns[i]).abs() > NUMERIC_TOLERANCE
        {
            return Err(Issue::Conflict);
        }
    }
    Ok(BrinsonPeriod {
        period,
        benchmark,
        portfolio_return: returns[0],
        benchmark_return: returns[1],
        groups,
    })
}

#[derive(Debug)]
pub struct LinkedAttribution {
    pub active_return: f64,
    pub groups: BTreeMap<Uuid, Effects>,
    pub discrepancy: f64,
}

/// Cariño linking reconciles to the difference of compounded total returns.
pub fn link_brinson(periods: &[BrinsonPeriod]) -> Analysis<LinkedAttribution> {
    let first = periods.first().ok_or(Issue::Insufficient)?;
    if periods.len() > MAX_SAMPLES {
        return Err(Issue::Limit);
    }
    if periods
        .windows(2)
        .any(|p| p[0].period.end != p[1].period.start)
        || periods.iter().any(|p| p.benchmark != first.benchmark)
    {
        return Err(Issue::Incompatible);
    }
    let mut logs = [Sum::default(); 2];
    let k = |p: f64, b: f64| -> Analysis<f64> {
        if p <= -1.0 || b <= -1.0 {
            return Err(Issue::Undefined);
        }
        let diff = p - b;
        finite(if diff == 0.0 {
            1.0 / (1.0 + b)
        } else {
            (diff / (1.0 + b)).ln_1p() / diff
        })
    };
    for p in periods {
        if p.portfolio_return <= -1.0 || p.benchmark_return <= -1.0 {
            return Err(Issue::Undefined);
        }
        logs[0].add(p.portfolio_return.ln_1p());
        logs[1].add(p.benchmark_return.ln_1p());
    }
    let portfolio = finite(logs[0].value()?.exp_m1())?;
    let benchmark = finite(logs[1].value()?.exp_m1())?;
    let overall = k(portfolio, benchmark)?;
    let mut groups = BTreeMap::<Uuid, [Sum; 3]>::new();
    for period in periods {
        let adjust = k(period.portfolio_return, period.benchmark_return)? / overall;
        for (&group, &effect) in &period.groups {
            let bucket = groups.entry(group).or_default();
            bucket[0].add(adjust * effect.allocation);
            bucket[1].add(adjust * effect.selection);
            bucket[2].add(adjust * effect.interaction);
        }
    }
    let mut total = Sum::default();
    let mut out = BTreeMap::new();
    for (group, [allocation, selection, interaction]) in groups {
        let effects = Effects {
            allocation: allocation.value()?,
            selection: selection.value()?,
            interaction: interaction.value()?,
        };
        total.add(effects.total());
        out.insert(group, effects);
    }
    let active = portfolio - benchmark;
    let discrepancy = finite(total.value()? - active)?;
    if discrepancy.abs() > NUMERIC_TOLERANCE * active.abs().max(1.0) {
        return Err(Issue::Conflict);
    }
    Ok(LinkedAttribution {
        active_return: active,
        groups: out,
        discrepancy,
    })
}
