use bigdecimal::BigDecimal;
use bigdecimal::num_bigint::{BigInt, Sign};

use super::{Fault, Result};
use crate::market_data::Decimal;

pub fn sum(a: i128, b: i128) -> Result<i128> {
    a.checked_add(b).ok_or(Fault::Overflow)
}

pub fn sub(a: i128, b: i128) -> Result<i128> {
    a.checked_sub(b).ok_or(Fault::Overflow)
}

pub fn exact(value: Decimal, scale: u8) -> Result<i128> {
    if value.scale > 18 || scale > 18 {
        return Err(Fault::Invalid);
    }
    let factor = 10_i128.pow(u32::from(scale.abs_diff(value.scale)));
    if scale >= value.scale {
        value.coefficient.checked_mul(factor).ok_or(Fault::Overflow)
    } else if value.coefficient % factor == 0 {
        Ok(value.coefficient / factor)
    } else {
        Err(Fault::Invalid)
    }
}

fn rounded(n: i128, d: i128) -> Result<i128> {
    let q = n / d;
    let r = (n % d).abs();
    if r > d - r || (r == d - r && q % 2 != 0) {
        sum(q, n.signum())
    } else {
        Ok(q)
    }
}

fn wide_rounded(n: BigInt, d: BigInt) -> Result<i128> {
    let q = &n / &d;
    let r = &n % &d;
    let magnitude = if r.sign() == Sign::Minus { -r } else { r };
    let rounded = if &magnitude * 2 > d || (&magnitude * 2 == d && &q % 2 != BigInt::from(0)) {
        q + if n.sign() == Sign::Minus { -1 } else { 1 }
    } else {
        q
    };
    i128::try_from(rounded).map_err(|_| Fault::Overflow)
}

pub fn portion(amount: i128, part: i128, whole: i128) -> Result<i128> {
    if !(0..=whole).contains(&part) || whole <= 0 {
        return Err(Fault::Invalid);
    }
    if part == whole {
        return Ok(amount);
    }
    if let Some(n) = amount.checked_mul(part) {
        rounded(n, whole)
    } else {
        wide_rounded(BigInt::from(amount) * part, whole.into())
    }
}

/// Round the combined product once, in the target currency minor unit.
pub fn product(factors: &[Decimal], scale: u8) -> Result<i128> {
    if scale > 18 || factors.len() > 3 || factors.iter().any(|value| value.scale > 18) {
        return Err(Fault::Invalid);
    }
    let from: i32 = factors.iter().map(|value| i32::from(value.scale)).sum();
    let shift = i32::from(scale) - from;
    let narrow = factors
        .iter()
        .try_fold(1_i128, |acc, x| acc.checked_mul(x.coefficient));
    if let (Some(n), Some(power)) = (narrow, 10_i128.checked_pow(shift.unsigned_abs())) {
        return if shift >= 0 {
            n.checked_mul(power).ok_or(Fault::Overflow)
        } else {
            rounded(n, power)
        };
    }
    let n = factors
        .iter()
        .fold(BigInt::from(1), |acc, x| acc * x.coefficient);
    let power = BigInt::from(10).pow(shift.unsigned_abs());
    if shift >= 0 {
        i128::try_from(n * power).map_err(|_| Fault::Overflow)
    } else {
        wide_rounded(n, power)
    }
}

pub(crate) fn ratio_product(
    factors: &[Decimal; 2],
    scale: u8,
    numerator: i128,
    denominator: i128,
) -> Result<i128> {
    if scale > 18 || denominator <= 0 || factors.iter().any(|value| value.scale > 18) {
        return Err(Fault::Invalid);
    }
    let shift = i32::from(scale) - i32::from(factors[0].scale) - i32::from(factors[1].scale);
    let n = BigInt::from(numerator) * factors[0].coefficient * factors[1].coefficient;
    let factor = BigInt::from(10).pow(shift.unsigned_abs());
    if shift >= 0 {
        wide_rounded(n * factor, denominator.into())
    } else {
        wide_rounded(n, factor * denominator)
    }
}

pub fn from_sql(value: BigDecimal, scale: u8) -> Result<Decimal> {
    let (coefficient, from) = value.into_bigint_and_scale();
    let coefficient = i128::try_from(coefficient).map_err(|_| Fault::Overflow)?;
    let from = u8::try_from(from).map_err(|_| Fault::Invalid)?;
    Ok(Decimal::new(
        exact(Decimal::new(coefficient, from), scale)?,
        scale,
    ))
}
