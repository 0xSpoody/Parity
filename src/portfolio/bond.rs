use chrono::{Datelike, NaiveDate};

use super::{Fault, Result, amount::ratio_product};
use crate::market_data::Decimal;

/// The observation must identify the operative coupon terms and start of the period.
/// Calendar adjustments, ex-coupon rules and other accrual conventions are separate inputs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DayCount {
    Actual360,
    Actual365Fixed,
    ThirtyE360,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CouponPeriod {
    pub face_per_quote_unit: Decimal,
    pub annual_rate: Decimal,
    pub from: NaiveDate,
    pub until: NaiveDate,
    pub day_count: DayCount,
}

impl CouponPeriod {
    /// Exact simple fixed-rate accrual, rounded once at the caller's precision.
    pub fn accrued_at(self, date: NaiveDate, scale: u8) -> Result<Decimal> {
        if self.face_per_quote_unit.coefficient <= 0
            || self.annual_rate.coefficient < 0
            || self.from >= self.until
            || date < self.from
            || date > self.until
        {
            return Err(Fault::Invalid);
        }
        let actual = (date - self.from).num_days();
        let (days, year) = match self.day_count {
            DayCount::Actual360 => (actual, 360),
            DayCount::Actual365Fixed => (actual, 365),
            DayCount::ThirtyE360 => {
                let index = |day: NaiveDate| {
                    i64::from(day.year()) * 360
                        + i64::from(day.month()) * 30
                        + i64::from(day.day().min(30))
                };
                (index(date) - index(self.from), 360)
            }
        };
        if !(0..=366).contains(&days) {
            return Err(Fault::Invalid);
        }
        let coefficient = ratio_product(
            &[self.face_per_quote_unit, self.annual_rate],
            scale,
            days.into(),
            year,
        )?;
        Ok(Decimal::new(coefficient, scale))
    }
}
