//! Versioned, read-only portfolio analytics over authorized accounting evidence.

mod attribution;
mod instruments;
mod performance;
mod risk;
mod valuation;

pub use attribution::*;
pub use instruments::*;
pub use performance::*;
pub use risk::*;
pub(super) use valuation::CapturedJournal;
pub use valuation::*;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::Scope;
use crate::market_data::Decimal;

pub const METHODOLOGY_VERSION: u16 = 1;
pub const MAX_SAMPLES: usize = 10_000;
pub const NUMERIC_TOLERANCE: f64 = 1e-10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Issue {
    Invalid,
    Insufficient,
    Undefined,
    Missing,
    Stale,
    Incomplete,
    Incompatible,
    Unauthorized,
    Conflict,
    Limit,
    Overflow,
    NoRoot,
    AmbiguousRoot,
    OutsideDomain,
    NonConvergent,
}

impl std::fmt::Display for Issue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "portfolio analytics: {self:?}")
    }
}

impl std::error::Error for Issue {}

impl From<super::Fault> for Issue {
    fn from(error: super::Fault) -> Self {
        match error {
            super::Fault::Overflow => Self::Overflow,
            super::Fault::Conflict => Self::Conflict,
            super::Fault::Scope => Self::Unauthorized,
            super::Fault::Unsupported
            | super::Fault::MissingBasis
            | super::Fault::MissingSettlement => Self::Incomplete,
            super::Fault::RepairLimit => Self::Limit,
            super::Fault::Corrupt | super::Fault::Invalid => Self::Invalid,
        }
    }
}

pub type Analysis<T> = Result<T, Issue>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Period {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

impl Period {
    pub fn new(start: DateTime<Utc>, end: DateTime<Utc>) -> Analysis<Self> {
        (start < end)
            .then_some(Self { start, end })
            .ok_or(Issue::Invalid)
    }

    pub fn seconds(self) -> Analysis<f64> {
        let duration = (self.end - self.start).as_seconds_f64();
        if duration > 0.0 {
            Ok(duration)
        } else {
            Err(Issue::Invalid)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricFamily {
    HistoricalValuation,
    InvestmentPerformance,
    StatisticalRisk,
    BenchmarkRisk,
    Drawdown,
    TailRisk,
    Exposure,
    Attribution,
    FixedIncome,
    Derivatives,
    Scenario,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookRevision {
    pub scope: Scope,
    pub version: i64,
}

#[derive(Clone, Debug)]
pub struct Methodology {
    pub family: MetricFamily,
    pub metric: &'static str,
    pub version: u16,
    pub period: Period,
    pub reporting_currency: Uuid,
    pub books: Vec<BookRevision>,
    pub benchmark: Option<Uuid>,
    pub risk_free_source: Option<Uuid>,
    pub input_revision: Uuid,
    pub computed_at: DateTime<Utc>,
    pub fresh_until: Option<DateTime<Utc>>,
    pub samples: usize,
    pub numeric_tolerance: f64,
}

impl Methodology {
    pub fn report<T>(self, result: Analysis<T>) -> Analysis<Report<T>> {
        self.period.seconds()?;
        if self.version != METHODOLOGY_VERSION
            || self.metric.is_empty()
            || self.reporting_currency.is_nil()
            || self.input_revision.is_nil()
            || self.samples > MAX_SAMPLES
            || self.numeric_tolerance <= 0.0
            || !self.numeric_tolerance.is_finite()
        {
            return Err(Issue::Invalid);
        }
        Ok(Report {
            methodology: self,
            result,
        })
    }
}
#[derive(Clone, Debug)]
pub struct Report<T> {
    pub methodology: Methodology,
    pub result: Analysis<T>,
}

fn finite(value: f64) -> Analysis<f64> {
    value.is_finite().then_some(value).ok_or(Issue::Overflow)
}

fn ratio(numerator: f64, denominator: f64) -> Analysis<f64> {
    if denominator == 0.0 {
        return Err(Issue::Undefined);
    }
    finite(numerator / denominator)
}

fn decimal(value: Decimal) -> Analysis<f64> {
    if value.scale > 18 {
        return Err(Issue::Invalid);
    }
    Ok(value.coefficient as f64 / 10_f64.powi(i32::from(value.scale)))
}

/// Compensated summation for finite statistical contributions.
#[derive(Clone, Copy, Debug, Default)]
struct Sum {
    value: f64,
    correction: f64,
}

impl Sum {
    fn add(&mut self, value: f64) {
        let adjusted = value - self.correction;
        let next = self.value + adjusted;
        self.correction = (next - self.value) - adjusted;
        self.value = next;
    }

    fn value(self) -> Analysis<f64> {
        finite(self.value)
    }
}
