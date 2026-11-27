use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, Utc};
use uuid::Uuid;

use super::{Analysis, Issue, MAX_SAMPLES, NUMERIC_TOLERANCE, Period, Sum, finite, ratio};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReturnConvention {
    Price,
    GrossTotal,
    NetTotal,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ReturnObservation {
    pub period: Period,
    /// Fractional return, so 0.05 represents five percent.
    pub value: f64,
}

/// Timestamp alignment is exact. The only gaps accepted by the constructor are
/// explicit uncovered intervals between observations.
#[derive(Clone, Debug)]
pub struct ReturnSeries {
    pub currency: Uuid,
    pub convention: ReturnConvention,
    observations: Vec<ReturnObservation>,
}

impl ReturnSeries {
    pub fn new(
        currency: Uuid,
        convention: ReturnConvention,
        observations: Vec<ReturnObservation>,
    ) -> Analysis<Self> {
        if observations.len() > MAX_SAMPLES {
            return Err(Issue::Limit);
        }
        if currency.is_nil()
            || observations
                .iter()
                .any(|x| x.period.start >= x.period.end || !x.value.is_finite() || x.value < -1.0)
            || observations
                .windows(2)
                .any(|x| x[0].period.end > x[1].period.start)
        {
            return Err(Issue::Invalid);
        }
        if observations.is_empty() {
            return Err(Issue::Insufficient);
        }
        Ok(Self {
            currency,
            convention,
            observations,
        })
    }

    pub fn observations(&self) -> &[ReturnObservation] {
        &self.observations
    }

    pub fn cumulative(&self) -> Analysis<f64> {
        compound(&self.observations)
    }

    pub fn annualized(&self, minimum_days: u32) -> Analysis<f64> {
        let start = self.observations[0].period.start;
        let end = self
            .observations
            .last()
            .ok_or(Issue::Insufficient)?
            .period
            .end;
        annualized(self.cumulative()?, Period { start, end }, minimum_days)
    }

    pub fn rolling(&self, window: usize) -> Analysis<Vec<ReturnObservation>> {
        if window == 0 || window > self.observations.len() {
            return Err(Issue::Insufficient);
        }
        if !contiguous(&self.observations) {
            return Err(Issue::Missing);
        }
        let mut logs = Sum::default();
        let mut losses = 0;
        let mut out = Vec::with_capacity(self.observations.len() - window + 1);
        for (i, entry) in self.observations.iter().enumerate() {
            let mut update = |value: f64, sign: i32| {
                if value == -1.0 {
                    losses += sign;
                } else {
                    logs.add(f64::from(sign) * value.ln_1p());
                }
            };
            update(entry.value, 1);
            if i >= window {
                update(self.observations[i - window].value, -1);
            }
            if i + 1 >= window {
                out.push(ReturnObservation {
                    period: Period {
                        start: self.observations[i + 1 - window].period.start,
                        end: entry.period.end,
                    },
                    value: if losses > 0 {
                        -1.0
                    } else {
                        finite(logs.value()?.exp_m1())?
                    },
                });
            }
        }
        Ok(out)
    }

    /// The caller supplies explicit calendar boundaries (including market timezone).
    /// Whole observations must tile each boundary exactly.
    pub fn calendar(&self, buckets: &[Period]) -> Analysis<Vec<ReturnObservation>> {
        if buckets.len() > MAX_SAMPLES {
            return Err(Issue::Limit);
        }
        if buckets.windows(2).any(|pair| pair[0].end > pair[1].start) {
            return Err(Issue::Invalid);
        }
        buckets
            .iter()
            .map(|&period| {
                period.seconds()?;
                let start = self
                    .observations
                    .partition_point(|x| x.period.start < period.start);
                let end = self
                    .observations
                    .partition_point(|x| x.period.end <= period.end);
                let window = self.observations.get(start..end).ok_or(Issue::Missing)?;
                if window
                    .first()
                    .is_none_or(|x| x.period.start != period.start)
                    || window.last().is_none_or(|x| x.period.end != period.end)
                {
                    return Err(Issue::Missing);
                }
                Ok(ReturnObservation {
                    period,
                    value: compound(window)?,
                })
            })
            .collect()
    }
}

pub(super) fn contiguous(data: &[ReturnObservation]) -> bool {
    data.windows(2)
        .all(|x| x[0].period.end == x[1].period.start)
}

pub(super) fn compound(data: &[ReturnObservation]) -> Analysis<f64> {
    if data.is_empty() {
        return Err(Issue::Insufficient);
    }
    if !contiguous(data) {
        return Err(Issue::Missing);
    }
    let mut logs = Sum::default();
    for item in data {
        if item.value == -1.0 {
            return Ok(-1.0);
        }
        logs.add(item.value.ln_1p());
    }
    finite(logs.value()?.exp_m1())
}

pub fn annualized(value: f64, period: Period, minimum_days: u32) -> Analysis<f64> {
    if !value.is_finite() || value < -1.0 || minimum_days == 0 {
        return Err(Issue::Invalid);
    }
    let days = period.seconds()? / 86_400.0;
    if days < f64::from(minimum_days) {
        return Err(Issue::Insufficient);
    }
    finite((value.ln_1p() * 365.0 / days).exp_m1())
}

/// All amounts are reporting-currency minor units. Positive flows enter the book.
#[derive(Clone, Copy, Debug)]
pub struct ExternalFlow {
    pub time: DateTime<Utc>,
    pub amount: i128,
}

/// Pre- and post-flow values at the same effective cut. The closing valuation
/// includes any closing-boundary external flow.
#[derive(Clone, Copy, Debug)]
pub struct FlowBoundary {
    pub flow: ExternalFlow,
    pub before: i128,
    pub after: i128,
}

#[derive(Clone, Copy, Debug)]
pub struct InvestmentPeriod {
    pub period: Period,
    pub opening: i128,
    pub closing: i128,
}

impl InvestmentPeriod {
    fn validate_flows(self, flows: impl IntoIterator<Item = ExternalFlow>) -> Analysis<i128> {
        self.period.seconds()?;
        let mut last = self.period.start;
        let mut total = 0_i128;
        for flow in flows {
            if flow.time <= last || flow.time > self.period.end || flow.amount == 0 {
                return Err(Issue::Invalid);
            }
            total = total.checked_add(flow.amount).ok_or(Issue::Overflow)?;
            last = flow.time;
        }
        Ok(total)
    }

    pub fn absolute(self, flows: &[ExternalFlow]) -> Analysis<i128> {
        let flows = self.validate_flows(flows.iter().copied())?;
        self.closing
            .checked_sub(self.opening)
            .and_then(|change| change.checked_sub(flows))
            .ok_or(Issue::Overflow)
    }

    pub fn holding_period(self) -> Analysis<f64> {
        self.period.seconds()?;
        holding(self.opening, self.closing)
    }

    /// An approximation using elapsed UTC seconds and end-of-boundary cash flows.
    pub fn modified_dietz(self, flows: &[ExternalFlow]) -> Analysis<f64> {
        let profit = self.absolute(flows)?;
        let total_seconds = self.period.seconds()?;
        let mut capital = Sum::default();
        capital.add(self.opening as f64);
        for flow in flows {
            let weight = (self.period.end - flow.time).as_seconds_f64() / total_seconds;
            capital.add(weight * flow.amount as f64);
        }
        let base = capital.value()?;
        if base <= 0.0 {
            return Err(Issue::Undefined);
        }
        ratio(profit as f64, base)
    }

    pub fn time_weighted(
        self,
        flows: &[ExternalFlow],
        boundaries: &[FlowBoundary],
    ) -> Analysis<f64> {
        self.validate_flows(flows.iter().copied())?;
        if flows.len() != boundaries.len() {
            return Err(Issue::Missing);
        }
        let mut beginning = self.opening;
        let mut logs = Sum::default();
        let mut wiped_out = false;
        for (flow, boundary) in flows.iter().zip(boundaries) {
            if flow.time != boundary.flow.time
                || flow.amount != boundary.flow.amount
                || boundary.before.checked_add(flow.amount) != Some(boundary.after)
                || boundary.after < 0
            {
                return Err(Issue::Conflict);
            }
            let value = holding(beginning, boundary.before)?;
            if value == -1.0 {
                wiped_out = true;
            } else {
                logs.add(value.ln_1p());
            }
            beginning = boundary.after;
        }
        if flows.last().is_some_and(|x| x.time == self.period.end) {
            if beginning != self.closing {
                return Err(Issue::Conflict);
            }
        } else {
            let value = holding(beginning, self.closing)?;
            if value == -1.0 {
                wiped_out = true;
            } else {
                logs.add(value.ln_1p());
            }
        }
        if wiped_out {
            Ok(-1.0)
        } else {
            finite(logs.value()?.exp_m1())
        }
    }
}

fn holding(open: i128, close: i128) -> Analysis<f64> {
    if open <= 0 || close < 0 {
        return Err(Issue::Undefined);
    }
    ratio(
        close.checked_sub(open).ok_or(Issue::Overflow)? as f64,
        open as f64,
    )
}

#[derive(Clone, Copy, Debug)]
pub struct DatedCash {
    pub date: NaiveDate,
    /// Investor viewpoint. Invested cash is negative and proceeds are positive.
    pub amount: i128,
}

#[derive(Clone, Copy, Debug)]
pub struct YieldRoot {
    pub annual_rate: f64,
    pub relative_residual: f64,
    pub iterations: u32,
}

/// Actual/365 fixed, with a single-root certificate for one sign change in
/// the date-aggregated cash stream. Other sign patterns remain ambiguous even
/// when a local numerical search could locate a candidate.
pub fn xirr(cash: &[DatedCash]) -> Analysis<YieldRoot> {
    if cash.len() > MAX_SAMPLES {
        return Err(Issue::Limit);
    }
    let mut dated = BTreeMap::<NaiveDate, i128>::new();
    for item in cash {
        let prior = dated.entry(item.date).or_default();
        *prior = prior.checked_add(item.amount).ok_or(Issue::Overflow)?;
    }
    dated.retain(|_, amount| *amount != 0);
    let Some((&first, _)) = dated.first_key_value() else {
        return Err(Issue::Undefined);
    };
    let changes = dated
        .values()
        .zip(dated.values().skip(1))
        .filter(|(left, right)| left.signum() != right.signum())
        .count();
    match changes {
        0 => return Err(Issue::NoRoot),
        1 => (),
        _ => return Err(Issue::AmbiguousRoot),
    }
    let max = dated
        .values()
        .map(|x| x.unsigned_abs())
        .max()
        .ok_or(Issue::Insufficient)? as f64;
    let terms: Vec<_> = dated
        .into_iter()
        .map(|(date, amount)| {
            (
                (date - first).num_days() as f64 / 365.0,
                amount as f64 / max,
            )
        })
        .collect();
    let last = terms.last().ok_or(Issue::Insufficient)?.0;
    bisect(-20.0, 20.0, |log| {
        let origin = if log < 0.0 { last } else { 0.0 };
        let mut signed = Sum::default();
        let mut magnitude = Sum::default();
        for (year, value) in &terms {
            let discounted = value * (-log * (year - origin)).exp();
            signed.add(discounted);
            magnitude.add(discounted.abs());
        }
        ratio(signed.value()?, magnitude.value()?)
    })
}

pub(super) fn bisect(
    mut low: f64,
    mut high: f64,
    residual: impl Fn(f64) -> Analysis<f64>,
) -> Analysis<YieldRoot> {
    let mut at_low = residual(low)?;
    let at_high = residual(high)?;
    for (point, value) in [(low, at_low), (high, at_high)] {
        if value == 0.0 {
            return Ok(YieldRoot {
                annual_rate: point.exp_m1(),
                relative_residual: 0.0,
                iterations: 0,
            });
        }
    }
    if at_low.signum() == at_high.signum() {
        return Err(Issue::OutsideDomain);
    }
    for iterations in 1..=128 {
        let mid = f64::midpoint(low, high);
        let value = residual(mid)?;
        if value.abs() <= NUMERIC_TOLERANCE && (high - low <= 1e-12 || value == 0.0) {
            return Ok(YieldRoot {
                annual_rate: finite(mid.exp_m1())?,
                relative_residual: value.abs(),
                iterations,
            });
        }
        if value.signum() == at_low.signum() {
            low = mid;
            at_low = value;
        } else {
            high = mid;
        }
    }
    Err(Issue::NonConvergent)
}
