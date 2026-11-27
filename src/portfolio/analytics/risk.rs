use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{
    Analysis, Issue, MAX_SAMPLES, Period, ReturnObservation, ReturnSeries, Sum, compound,
    contiguous, finite, ratio,
};

#[derive(Clone, Copy, Debug)]
pub struct Sampling {
    pub periods_per_year: u16,
    pub minimum: usize,
}

impl Sampling {
    fn check(self, count: usize) -> Analysis<f64> {
        if self.periods_per_year == 0 || self.minimum < 2 {
            return Err(Issue::Invalid);
        }
        if count < self.minimum {
            return Err(Issue::Insufficient);
        }
        Ok(f64::from(self.periods_per_year))
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Moments {
    n: usize,
    x: f64,
    y: f64,
    xx: f64,
    yy: f64,
    xy: f64,
}

impl Moments {
    fn add(&mut self, x: f64, y: f64) {
        self.n += 1;
        let dx = x - self.x;
        let dy = y - self.y;
        self.x += dx / self.n as f64;
        self.y += dy / self.n as f64;
        self.xx += dx * (x - self.x);
        self.yy += dy * (y - self.y);
        self.xy += dx * (y - self.y);
    }

    fn remove(&mut self, x: f64, y: f64) {
        self.n -= 1;
        let dx = x - self.x;
        let dy = y - self.y;
        self.x -= dx / self.n as f64;
        self.y -= dy / self.n as f64;
        self.xx -= dx * (x - self.x);
        self.yy -= dy * (y - self.y);
        self.xy -= dx * (y - self.y);
    }

    fn variance(self, sample: bool) -> Analysis<f64> {
        let n = self
            .n
            .checked_sub(usize::from(sample))
            .ok_or(Issue::Insufficient)?;
        if n == 0 {
            return Err(Issue::Insufficient);
        }
        finite(self.xx / n as f64).map(|variance| variance.max(0.0))
    }

    fn correlation(self) -> Analysis<f64> {
        let xx = finite(self.xx)?;
        let yy = finite(self.yy)?;
        if xx <= 0.0 || yy <= 0.0 {
            return Err(Issue::Undefined);
        }
        ratio(self.xy / xx.sqrt(), yy.sqrt()).map(|x| x.clamp(-1.0, 1.0))
    }
}

#[derive(Debug)]
pub struct Statistics {
    pub count: usize,
    pub arithmetic_mean: f64,
    pub geometric_mean: f64,
    pub population_variance: f64,
    pub sample_variance: f64,
    pub sample_standard_deviation: f64,
    pub annualized_volatility: f64,
    pub downside_deviation: f64,
    pub semivariance_below_mean: f64,
    pub skewness: Analysis<f64>,
    pub excess_kurtosis: Analysis<f64>,
}

pub fn statistics(
    series: &ReturnSeries,
    sampling: Sampling,
    minimum_return: f64,
) -> Analysis<Statistics> {
    let data = series.observations();
    let annual = sampling.check(data.len())?;
    finite(minimum_return)?;
    let mut moments = Moments::default();
    let mut logs = Sum::default();
    let mut lower = Sum::default();
    let mut wiped_out = false;
    for entry in data {
        moments.add(entry.value, entry.value);
        if entry.value == -1.0 {
            wiped_out = true;
        } else {
            logs.add(entry.value.ln_1p());
        }
        lower.add((entry.value - minimum_return).min(0.0).powi(2));
    }
    let n = data.len();
    let population_variance = moments.variance(false)?;
    let sample_variance = moments.variance(true)?;
    let deviation = population_variance.sqrt();
    let mut semi = Sum::default();
    let mut third = Sum::default();
    let mut fourth = Sum::default();
    for entry in data {
        let diff = entry.value - moments.x;
        semi.add(diff.min(0.0).powi(2));
        if deviation > 0.0 {
            let standardized = diff / deviation;
            third.add(standardized.powi(3));
            fourth.add(standardized.powi(4));
        }
    }
    let shape = |sum: Sum, min| {
        if n < min {
            return Err(Issue::Insufficient);
        }
        if deviation == 0.0 {
            return Err(Issue::Undefined);
        }
        finite(sum.value()? / n as f64)
    };
    Ok(Statistics {
        count: n,
        arithmetic_mean: finite(moments.x)?,
        geometric_mean: if wiped_out {
            -1.0
        } else {
            finite((logs.value()? / n as f64).exp_m1())?
        },
        population_variance,
        sample_variance,
        sample_standard_deviation: sample_variance.sqrt(),
        annualized_volatility: finite(sample_variance.sqrt() * annual.sqrt())?,
        downside_deviation: (lower.value()? / n as f64).sqrt(),
        semivariance_below_mean: semi.value()? / n as f64,
        skewness: shape(third, 3),
        excess_kurtosis: shape(fourth, 4).map(|x| x - 3.0),
    })
}

fn compatible(a: &ReturnSeries, b: &ReturnSeries) -> Analysis<()> {
    if a.currency != b.currency || a.convention != b.convention {
        return Err(Issue::Incompatible);
    }
    Ok(())
}

fn aligned<const N: usize>(series: [&ReturnSeries; N]) -> Vec<(Period, [f64; N])> {
    let mut cursors = [0; N];
    let data = series.map(ReturnSeries::observations);
    let mut output = Vec::new();
    for entry in data[0] {
        let mut returns = [0.0; N];
        let mut available = true;
        for i in 0..N {
            while data[i]
                .get(cursors[i])
                .is_some_and(|sample| sample.period < entry.period)
            {
                cursors[i] += 1;
            }
            if let Some(sample) = data[i].get(cursors[i]).filter(|x| x.period == entry.period) {
                returns[i] = sample.value;
            } else {
                available = false;
                break;
            }
        }
        if available {
            output.push((entry.period, returns));
        }
    }
    output
}

#[derive(Debug)]
pub struct Dependence {
    pub count: usize,
    pub sample_covariance: f64,
    pub correlation: Analysis<f64>,
}

pub fn dependence(left: &ReturnSeries, right: &ReturnSeries) -> Analysis<Dependence> {
    compatible(left, right)?;
    let mut moments = Moments::default();
    for (_, [x, y]) in aligned([left, right]) {
        moments.add(x, y);
    }
    if moments.n < 2 {
        return Err(Issue::Insufficient);
    }
    Ok(Dependence {
        count: moments.n,
        sample_covariance: finite(moments.xy / (moments.n - 1) as f64)?,
        correlation: moments.correlation(),
    })
}

#[derive(Debug)]
pub struct WindowMetric {
    pub period: Period,
    pub value: Analysis<f64>,
}

fn rolling(
    data: &[(Period, [f64; 2])],
    window: usize,
    finish: impl Fn(Moments) -> Analysis<f64>,
) -> Analysis<Vec<WindowMetric>> {
    if window < 2 || window > data.len() {
        return Err(Issue::Insufficient);
    }
    let mut moments = Moments::default();
    let mut out = Vec::with_capacity(data.len() - window + 1);
    let mut start = 0;
    for (i, &(period, [x, y])) in data.iter().enumerate() {
        if i > 0 && period.start != data[i - 1].0.end {
            moments = Moments::default();
            start = i;
        }
        if i - start >= window {
            let [expired_x, expired_y] = data[i - window].1;
            moments.remove(expired_x, expired_y);
        }
        moments.add(x, y);
        if i + 1 - start >= window {
            let first = i + 1 - window;
            // Limit drift from inverse updates. Compare against a fresh local
            // window when subtraction has reached the precision boundary.
            if i.is_multiple_of(128) || moments.xx < 0.0 || moments.yy < 0.0 {
                moments = Moments::default();
                for &(_, [x, y]) in &data[first..=i] {
                    moments.add(x, y);
                }
            }
            out.push(WindowMetric {
                period: Period {
                    start: data[first].0.start,
                    end: period.end,
                },
                value: finish(moments),
            });
        }
    }
    if out.is_empty() {
        Err(Issue::Insufficient)
    } else {
        Ok(out)
    }
}

pub fn rolling_volatility(
    series: &ReturnSeries,
    window: usize,
    sampling: Sampling,
) -> Analysis<Vec<WindowMetric>> {
    let annual = sampling.check(window)?;
    let data: Vec<_> = series
        .observations()
        .iter()
        .map(|x| (x.period, [x.value, x.value]))
        .collect();
    rolling(&data, window, |m| {
        finite(m.variance(true)?.sqrt() * annual.sqrt())
    })
}

pub fn rolling_correlation(
    left: &ReturnSeries,
    right: &ReturnSeries,
    window: usize,
) -> Analysis<Vec<WindowMetric>> {
    compatible(left, right)?;
    rolling(&aligned([left, right]), window, Moments::correlation)
}

#[derive(Debug)]
pub struct CovarianceRisk {
    pub samples: usize,
    pub covariance: Vec<Vec<f64>>,
    pub variance: f64,
    pub volatility: f64,
    pub marginal: Analysis<Vec<f64>>,
    pub component: Analysis<Vec<f64>>,
    pub diversification_ratio: Analysis<f64>,
}

/// One complete-case timeline across every asset. The matrix is sample
/// covariance per period. Reported risk and contributions are annualized.
pub fn portfolio_risk(
    series: &[&ReturnSeries],
    weights: &[f64],
    sampling: Sampling,
) -> Analysis<CovarianceRisk> {
    let n = series.len();
    if n == 0 || weights.len() != n || weights.iter().any(|x| !x.is_finite()) {
        return Err(Issue::Invalid);
    }
    if n > 64 {
        return Err(Issue::Limit);
    }
    for each in &series[1..] {
        compatible(series[0], each)?;
    }
    let mut cursors = vec![0; n];
    let mut rows = vec![0.0; n];
    let mut moments = vec![vec![Moments::default(); n]; n];
    let mut aggregate = Moments::default();
    for sample in series[0].observations() {
        let mut available = true;
        for (i, each) in series.iter().enumerate() {
            let data = each.observations();
            while data
                .get(cursors[i])
                .is_some_and(|x| x.period < sample.period)
            {
                cursors[i] += 1;
            }
            let Some(entry) = data.get(cursors[i]).filter(|x| x.period == sample.period) else {
                available = false;
                break;
            };
            rows[i] = entry.value;
        }
        if available {
            let mut total = Sum::default();
            for i in 0..n {
                total.add(rows[i] * weights[i]);
                for j in 0..=i {
                    moments[i][j].add(rows[i], rows[j]);
                }
            }
            let total = total.value()?;
            aggregate.add(total, total);
        }
    }
    let annual = sampling.check(aggregate.n)?;
    let mut covariance = vec![vec![0.0; n]; n];
    for i in 0..n {
        for j in 0..=i {
            let value = finite(moments[i][j].xy / (aggregate.n - 1) as f64)?;
            covariance[i][j] = value;
            covariance[j][i] = value;
        }
    }
    let variance = finite(annual * aggregate.variance(true)?)?;
    let volatility = variance.sqrt();
    let marginal: Analysis<Vec<_>> = covariance
        .iter()
        .map(|row| {
            let mut weighted = Sum::default();
            for (value, weight) in row.iter().zip(weights) {
                weighted.add(value * weight);
            }
            ratio(annual * weighted.value()?, volatility)
        })
        .collect();
    let component = marginal.as_ref().map_err(|e| *e).and_then(|values| {
        values
            .iter()
            .zip(weights)
            .map(|(value, weight)| finite(value * weight))
            .collect()
    });
    let mut individual = Sum::default();
    for i in 0..n {
        individual.add(weights[i].abs() * (annual * covariance[i][i].max(0.0)).sqrt());
    }
    Ok(CovarianceRisk {
        samples: aggregate.n,
        covariance,
        variance,
        volatility,
        marginal,
        component,
        diversification_ratio: ratio(individual.value()?, volatility),
    })
}

#[derive(Debug)]
pub struct BenchmarkRisk {
    pub benchmark: Uuid,
    pub risk_free_source: Uuid,
    pub samples: usize,
    pub sharpe: Analysis<f64>,
    pub sortino: Analysis<f64>,
    pub treynor: Analysis<f64>,
    pub calmar: Analysis<f64>,
    pub omega: Analysis<f64>,
    pub jensen_alpha: Analysis<f64>,
    pub beta: Analysis<f64>,
    pub correlation: Analysis<f64>,
    pub information_ratio: Analysis<f64>,
    pub tracking_error: f64,
    pub upside_capture: Analysis<f64>,
    pub downside_capture: Analysis<f64>,
    pub mean_active_return: f64,
}

pub struct BenchmarkInputs<'a> {
    pub benchmark: Uuid,
    pub risk_free_source: Uuid,
    pub portfolio: &'a ReturnSeries,
    pub reference: &'a ReturnSeries,
    pub risk_free: &'a ReturnSeries,
    pub sampling: Sampling,
    pub minimum_acceptable: f64,
    pub minimum_calmar_days: u32,
}

pub fn benchmark_risk(input: BenchmarkInputs<'_>) -> Analysis<BenchmarkRisk> {
    let BenchmarkInputs {
        benchmark,
        risk_free_source,
        portfolio,
        reference,
        risk_free,
        sampling,
        minimum_acceptable,
        minimum_calmar_days,
    } = input;
    compatible(portfolio, reference)?;
    if portfolio.currency != risk_free.currency || benchmark.is_nil() || risk_free_source.is_nil() {
        return Err(Issue::Incompatible);
    }
    finite(minimum_acceptable)?;
    let data = aligned([portfolio, reference, risk_free]);
    let annual = sampling.check(data.len())?;
    let mut excess = Moments::default();
    let mut raw = Moments::default();
    let mut active = Moments::default();
    let (mut gain, mut loss) = (Sum::default(), Sum::default());
    let mut downside = Sum::default();
    let (mut up, mut down) = (Moments::default(), Moments::default());
    for &(_, [p, b, rf]) in &data {
        raw.add(p, b);
        excess.add(p - rf, b - rf);
        active.add(p - b, p - b);
        let diff = p - minimum_acceptable;
        gain.add(diff.max(0.0));
        loss.add(-diff.min(0.0));
        downside.add(diff.min(0.0).powi(2));
        if b > 0.0 {
            up.add(p, b);
        }
        if b < 0.0 {
            down.add(p, b);
        }
    }
    let beta = ratio(excess.xy, excess.yy);
    let tracking_error = finite(active.variance(true)?.sqrt() * annual.sqrt())?;
    let calmar = (|| {
        let data = portfolio.observations();
        let period = Period {
            start: data[0].period.start,
            end: data.last().ok_or(Issue::Insufficient)?.period.end,
        };
        let growth = super::annualized(compound(data)?, period, minimum_calmar_days)?;
        ratio(growth, drawdowns(portfolio)?.maximum.loss)
    })();
    Ok(BenchmarkRisk {
        benchmark,
        risk_free_source,
        samples: data.len(),
        sharpe: ratio(excess.x * annual.sqrt(), excess.variance(true)?.sqrt()),
        sortino: ratio(
            (raw.x - minimum_acceptable) * annual.sqrt(),
            (downside.value()? / data.len() as f64).sqrt(),
        ),
        treynor: beta.and_then(|value| ratio(excess.x * annual, value)),
        calmar,
        omega: ratio(gain.value()?, loss.value()?),
        jensen_alpha: beta.and_then(|value| finite(annual * (excess.x - value * excess.y))),
        beta,
        correlation: raw.correlation(),
        information_ratio: ratio(active.x * annual, tracking_error),
        tracking_error,
        upside_capture: ratio(up.x, up.y),
        downside_capture: ratio(down.x, down.y),
        mean_active_return: finite(active.x)?,
    })
}

#[derive(Clone, Copy, Debug)]
pub struct DrawdownEpisode {
    pub peak: DateTime<Utc>,
    pub trough: DateTime<Utc>,
    pub recovered: Option<DateTime<Utc>>,
    pub through: DateTime<Utc>,
    /// Positive loss from peak to trough.
    pub loss: f64,
}

impl DrawdownEpisode {
    pub fn descent_seconds(self) -> f64 {
        (self.trough - self.peak).as_seconds_f64()
    }
    pub fn underwater_seconds(self) -> f64 {
        (self.through - self.peak).as_seconds_f64()
    }
    pub fn recovery_seconds(self) -> Option<f64> {
        self.recovered
            .map(|date| (date - self.trough).as_seconds_f64())
    }
}

#[derive(Debug)]
pub struct Drawdowns {
    pub current_loss: f64,
    pub maximum: DrawdownEpisode,
    pub episodes: Vec<DrawdownEpisode>,
}

pub fn drawdowns(series: &ReturnSeries) -> Analysis<Drawdowns> {
    let data = series.observations();
    if !contiguous(data) {
        return Err(Issue::Missing);
    }
    Ok(drawdown_range(data))
}

fn drawdown_range(data: &[ReturnObservation]) -> Drawdowns {
    let mut log = 0.0_f64;
    let mut peak = 0.0;
    let mut peak_date = data[0].period.start;
    let mut episodes = Vec::new();
    let mut pending: Option<DrawdownEpisode> = None;
    let mut current_loss = 0.0;
    let mut maximum = DrawdownEpisode {
        peak: peak_date,
        trough: peak_date,
        recovered: None,
        through: peak_date,
        loss: 0.0,
    };
    for item in data {
        log += item.value.ln_1p();
        let end = item.period.end;
        if log >= peak - 1e-14 {
            current_loss = 0.0;
            if let Some(mut episode) = pending.take() {
                episode.recovered = Some(end);
                episode.through = end;
                episodes.push(episode);
            }
            peak = log.max(peak);
            peak_date = end;
        } else {
            current_loss = -(log - peak).exp_m1();
            let episode = pending.get_or_insert(DrawdownEpisode {
                peak: peak_date,
                trough: end,
                recovered: None,
                through: end,
                loss: current_loss,
            });
            episode.through = end;
            if current_loss > episode.loss {
                episode.trough = end;
                episode.loss = current_loss;
            }
        }
    }
    if let Some(episode) = pending {
        episodes.push(episode);
    }
    for &episode in &episodes {
        if episode.loss > maximum.loss {
            maximum = episode;
        }
    }
    Drawdowns {
        current_loss,
        maximum,
        episodes,
    }
}

pub fn rolling_drawdown(series: &ReturnSeries, window: usize) -> Analysis<Vec<WindowMetric>> {
    let data = series.observations();
    if window == 0 || window > data.len() {
        return Err(Issue::Insufficient);
    }
    if data.len() * window > 5_000_000 {
        return Err(Issue::Limit);
    }
    if !contiguous(data) {
        return Err(Issue::Missing);
    }
    Ok(data
        .windows(window)
        .map(|slice| WindowMetric {
            period: Period {
                start: slice[0].period.start,
                end: slice[window - 1].period.end,
            },
            value: Ok(drawdown_range(slice).maximum.loss),
        })
        .collect())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LossUnit {
    FractionalReturn,
    ReportingCurrency,
}

#[derive(Clone, Copy, Debug)]
pub enum TailModel {
    Historical,
    NormalLinear,
}

#[derive(Clone, Copy, Debug)]
pub struct TailEstimate {
    pub count: usize,
    pub confidence: f64,
    pub unit: LossUnit,
    pub var: f64,
    pub expected_shortfall: f64,
    pub model: TailModel,
    pub nonlinear_exposure: bool,
}

pub fn tail_risk(
    losses: &[f64],
    confidence: f64,
    unit: LossUnit,
    model: TailModel,
    nonlinear_exposure: bool,
) -> Analysis<TailEstimate> {
    if losses.len() > MAX_SAMPLES {
        return Err(Issue::Limit);
    }
    if !confidence.is_finite()
        || !(0.5..1.0).contains(&confidence)
        || losses.iter().any(|x| !x.is_finite())
    {
        return Err(Issue::Invalid);
    }
    let n = losses.len();
    let tail = (1.0 - confidence) * n as f64;
    if n < 20 || tail < 1.0 - 1e-12 {
        return Err(Issue::Insufficient);
    }
    let (var, expected_shortfall) = match model {
        TailModel::Historical => {
            let mut sorted = losses.to_vec();
            sorted.sort_unstable_by(f64::total_cmp);
            let rank = (confidence * n as f64).ceil() as usize;
            let count = (tail.floor() as usize).min(n);
            let mut average = Sum::default();
            for &loss in sorted.iter().rev().take(count) {
                average.add(loss / tail);
            }
            if count < n {
                average.add(sorted[n - count - 1] * ((tail - count as f64) / tail));
            }
            (sorted[rank - 1], average.value()?)
        }
        TailModel::NormalLinear => {
            if nonlinear_exposure {
                return Err(Issue::Incompatible);
            }
            let mut m = Moments::default();
            for &loss in losses {
                m.add(loss, loss);
            }
            let z = normal_quantile_upper(confidence);
            let density = (-0.5 * z * z).exp() / (2.0 * std::f64::consts::PI).sqrt();
            let deviation = m.variance(true)?.sqrt();
            (
                m.x + deviation * z,
                m.x + deviation * density / (1.0 - confidence),
            )
        }
    };
    Ok(TailEstimate {
        count: n,
        confidence,
        unit,
        var: finite(var)?,
        expected_shortfall: finite(expected_shortfall)?,
        model,
        nonlinear_exposure,
    })
}

// Acklam rational approximation, p >= 0.5. The modeled result uses a
// separate 1e-7 relative numerical tolerance.
fn normal_quantile_upper(p: f64) -> f64 {
    let polynomial =
        |x: f64, coefficients: &[f64]| coefficients.iter().fold(0.0_f64, |v, &c| v.mul_add(x, c));
    if p > 0.97575 {
        let q = (-2.0 * (-p).ln_1p()).sqrt();
        -polynomial(
            q,
            &[
                -0.007784894002430293,
                -0.3223964580411365,
                -2.400758277161838,
                -2.549732539343734,
                4.374664141464968,
                2.938163982698783,
            ],
        ) / polynomial(
            q,
            &[
                0.007784695709041462,
                0.3224671290700398,
                2.445134137142996,
                3.754408661907416,
                1.0,
            ],
        )
    } else {
        let q = p - 0.5;
        let r = q * q;
        q * polynomial(
            r,
            &[
                -39.69683028665376,
                220.9460984245205,
                -275.9285104469687,
                138.357_751_867_269,
                -30.66479806614716,
                2.506628277459239,
            ],
        ) / polynomial(
            r,
            &[
                -54.47609879822406,
                161.5858368580409,
                -155.6989798598866,
                66.80131188771972,
                -13.28068155288572,
                1.0,
            ],
        )
    }
}

#[derive(Debug)]
pub struct TailException {
    pub period: Period,
    pub loss: f64,
    pub prior_var: f64,
}

/// Walk-forward historical VaR. Each forecast uses only prior losses.
pub fn backtest_var(
    series: &ReturnSeries,
    window: usize,
    confidence: f64,
) -> Analysis<Vec<TailException>> {
    let data = series.observations();
    if window >= data.len() || window == 0 {
        return Err(Issue::Insufficient);
    }
    if !contiguous(data) {
        return Err(Issue::Missing);
    }
    let mut losses = vec![0.0; window];
    let mut exceptions = Vec::new();
    for block in data.windows(window + 1) {
        for (loss, sample) in losses.iter_mut().zip(block) {
            *loss = -sample.value;
        }
        let forecast = tail_risk(
            &losses,
            confidence,
            LossUnit::FractionalReturn,
            TailModel::Historical,
            false,
        )?;
        let realized = &block[window];
        if -realized.value > forecast.var {
            exceptions.push(TailException {
                period: realized.period,
                loss: -realized.value,
                prior_var: forecast.var,
            });
        }
    }
    Ok(exceptions)
}
