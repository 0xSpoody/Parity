//! Upstox V3 daily equity and ETF history at the provider boundary.
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, FixedOffset, Months, NaiveDate, NaiveTime, Timelike};
use reqwest::{
    Client, StatusCode, Url,
    header::{AUTHORIZATION, HeaderValue, RETRY_AFTER},
};
use serde::Deserialize;
use serde_json::value::RawValue;
use sqlx::PgPool;

use crate::{history::eod::Bar, input::valid_isin};

pub mod live;
pub mod session;
mod snapshots;
pub use snapshots::{OhlcSnapshot, SnapshotPeriod};

pub const MAX_DAILY_BODY: usize = 2 * 1024 * 1024;
pub const MAX_MINUTE_BODY: usize = 8 * 1024 * 1024;
pub const MAX_DAILY_ROWS: usize = 3660;
const MAX_BODY: usize = 512 * 1024;

fn within_months(from: NaiveDate, through: NaiveDate, months: u32) -> bool {
    from <= through
        && from
            .checked_add_months(Months::new(months))
            .is_some_and(|end| through < end)
}

/// Private data transport. The caller must independently verify the scoped
/// dataset rights and canonical mapping before requesting or retaining data.
pub struct HistoricalClient {
    http: Client,
    bearer: HeaderValue,
    next_request: tokio::sync::Mutex<Instant>,
    history_lanes: Option<tokio::sync::Semaphore>,
    quota: Option<PgPool>,
}

pub struct DailyCapture {
    pub response: Vec<u8>,
    pub bars: Vec<Bar>,
}

pub struct MinuteCapture {
    pub response: Vec<u8>,
    pub bars: Vec<MinuteBar>,
}

#[derive(Debug)]
pub enum FetchError {
    InvalidRequest(anyhow::Error),
    Busy,
    QuotaUnavailable,
    Cooldown(Duration),
    Response(StatusCode),
    HistoricalWindowRejected(StatusCode),
    Transport,
    RequestTransport {
        stage: &'static str,
        reason: &'static str,
    },
    Oversized,
    Decode(anyhow::Error),
}

impl std::fmt::Display for FetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRequest(error) => write!(f, "invalid Upstox request: {error}"),
            Self::Decode(error) => write!(f, "invalid Upstox response: {error}"),
            Self::Busy => f.write_str("another Upstox request is active"),
            Self::QuotaUnavailable => f.write_str("the shared Upstox request quota is unavailable"),
            Self::Cooldown(delay) => write!(f, "Upstox request cooldown of {delay:?}"),
            Self::Response(StatusCode::UNAUTHORIZED) => {
                f.write_str("Upstox rejected the Analytics Token (HTTP 401)")
            }
            Self::Response(StatusCode::FORBIDDEN) => {
                f.write_str("Upstox refused market-data access (HTTP 403)")
            }
            Self::Response(status) => write!(f, "Upstox returned HTTP {status}"),
            Self::HistoricalWindowRejected(status) => {
                write!(
                    f,
                    "Upstox returned HTTP {status} (UDAPI1148, invalid historical date range)"
                )
            }
            Self::Transport => f.write_str("Upstox connection or response read failed"),
            Self::RequestTransport { stage, reason } => {
                write!(f, "Upstox {stage} failed ({reason})")
            }
            Self::Oversized => f.write_str("Upstox response exceeds the byte limit"),
        }
    }
}

impl std::error::Error for FetchError {}

fn transport_error(stage: &'static str, error: reqwest::Error) -> FetchError {
    let reason = if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connection error"
    } else {
        "transport error"
    };
    FetchError::RequestTransport { stage, reason }
}

impl HistoricalClient {
    pub fn new(token: &str) -> Result<Self> {
        let http = Self::builder().https_only(true).build()?;
        Self::with_client(http, token)
    }

    pub fn with_shared_quota(token: &str, quota: PgPool) -> Result<Self> {
        let mut client = Self::new(token)?;
        client.quota = Some(quota);
        Ok(client)
    }

    /// One pooled client for independent background windows. The database
    /// quota still accounts for requests across this and the live worker.
    pub fn with_history_lanes(token: &str, quota: PgPool, lanes: usize) -> Result<Self> {
        ensure!(
            (1..=4).contains(&lanes),
            "invalid historical request concurrency"
        );
        let mut client = Self::with_shared_quota(token, quota)?;
        client.history_lanes = Some(tokio::sync::Semaphore::new(lanes));
        Ok(client)
    }

    fn builder() -> reqwest::ClientBuilder {
        let _ = rustls::crypto::ring::default_provider().install_default();
        Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(4))
            .timeout(Duration::from_secs(12))
    }

    fn with_client(http: Client, token: &str) -> Result<Self> {
        ensure!(
            (1..=8192).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic()),
            "invalid Upstox credential format"
        );
        let material = zeroize::Zeroizing::new(format!("Bearer {token}"));
        let mut bearer =
            HeaderValue::from_str(&material).context("invalid Upstox credential header")?;
        bearer.set_sensitive(true);
        Ok(Self {
            http,
            bearer,
            next_request: tokio::sync::Mutex::new(Instant::now()),
            history_lanes: None,
            quota: None,
        })
    }

    pub async fn daily(&self, request: &DailyRequest<'_>) -> Result<Vec<Bar>, FetchError> {
        self.fetch(request, request.url().map_err(FetchError::InvalidRequest)?)
            .await
    }

    pub async fn capture_daily(
        &self,
        request: &DailyRequest<'_>,
    ) -> Result<DailyCapture, FetchError> {
        let response = self.fetch_daily_bytes(request).await?;
        let bars = request.decode(&response).map_err(FetchError::Decode)?;
        Ok(DailyCapture { response, bars })
    }

    pub async fn fetch_daily_bytes(
        &self,
        request: &DailyRequest<'_>,
    ) -> Result<Vec<u8>, FetchError> {
        self.get(
            request.url().map_err(FetchError::InvalidRequest)?,
            MAX_DAILY_BODY,
            true,
        )
        .await
    }

    pub async fn authorize_live(&self) -> Result<live::SocketTicket, FetchError> {
        let url = Url::parse(live::AUTHORIZE).expect("constant Upstox authorization URL");
        let body = zeroize::Zeroizing::new(self.get(url, live::MAX_AUTH_BODY, false).await?);
        live::SocketTicket::decode(&body).map_err(FetchError::Decode)
    }

    pub async fn capture_minute(
        &self,
        request: &MinuteRequest<'_>,
        current_session: bool,
    ) -> Result<MinuteCapture, FetchError> {
        let response = self.fetch_minute_bytes(request, current_session).await?;
        let bars = request.decode(&response).map_err(FetchError::Decode)?;
        Ok(MinuteCapture { response, bars })
    }

    pub async fn fetch_minute_bytes(
        &self,
        request: &MinuteRequest<'_>,
        current_session: bool,
    ) -> Result<Vec<u8>, FetchError> {
        let url = if current_session {
            request.intraday_url()
        } else {
            request.url()
        };
        self.get(
            url.map_err(FetchError::InvalidRequest)?,
            if current_session {
                MAX_BODY
            } else {
                MAX_MINUTE_BODY
            },
            !current_session,
        )
        .await
    }

    pub async fn capture_benchmark(
        &self,
        request: &BenchmarkDailyRequest<'_>,
    ) -> Result<Vec<u8>, FetchError> {
        let url = request.url().map_err(FetchError::InvalidRequest)?;
        self.get(url, MAX_BODY, true).await
    }

    async fn fetch(&self, request: &DailyRequest<'_>, url: Url) -> Result<Vec<Bar>, FetchError> {
        request
            .decode(&self.get(url, MAX_DAILY_BODY, true).await?)
            .map_err(FetchError::Decode)
    }

    async fn apply_quota(&self, background: bool, cooldown_seconds: i32) -> Result<(), FetchError> {
        let Some(pool) = &self.quota else {
            return Ok(());
        };
        let wait: i64 = tokio::time::timeout(
            Duration::from_secs(2),
            sqlx::query_scalar("SELECT history_slice.reserve_upstox_request($1,$2)")
                .bind(background)
                .bind(cooldown_seconds)
                .fetch_one(pool),
        )
        .await
        .map_err(|_| FetchError::QuotaUnavailable)?
        .map_err(|_| FetchError::QuotaUnavailable)?;
        if wait > 0 {
            return Err(FetchError::Cooldown(Duration::from_millis(wait as u64)));
        }
        Ok(())
    }

    async fn get(&self, url: Url, maximum: usize, background: bool) -> Result<Vec<u8>, FetchError> {
        // Reserve one request lane before sending. Busy and cooldown are typed
        // outcomes so callers cannot trigger an automatic retry storm.
        let mut next = if self.history_lanes.is_none() {
            let next = self.next_request.try_lock().map_err(|_| FetchError::Busy)?;
            let now = Instant::now();
            if *next > now {
                return Err(FetchError::Cooldown(*next - now));
            }
            Some(next)
        } else {
            None
        };
        let _lane = self
            .history_lanes
            .as_ref()
            .map(|lanes| lanes.try_acquire())
            .transpose()
            .map_err(|_| FetchError::Busy)?;
        self.apply_quota(background, 0).await?;
        if let Some(next) = &mut next {
            **next = Instant::now() + Duration::from_millis(200);
        }
        let mut response = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer.clone())
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await
            .map_err(|error| transport_error("request", error))?;
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let cooldown = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(retry_after)
                .unwrap_or(Duration::from_secs(60));
            if let Some(next) = &mut next {
                **next = Instant::now()
                    .checked_add(cooldown)
                    .unwrap_or_else(|| Instant::now() + Duration::from_secs(86_400));
            }
            self.apply_quota(background, cooldown.as_secs() as i32)
                .await?;
            return Err(FetchError::Cooldown(cooldown));
        }
        if status != StatusCode::OK {
            // Allow-list the historical date-range code. Response messages can
            // contain account details and must stay out of terminal output.
            if background && status.is_client_error() && retry_window_rejected(&mut response).await
            {
                return Err(FetchError::HistoricalWindowRejected(status));
            }
            return Err(FetchError::Response(status));
        }
        if response
            .content_length()
            .is_some_and(|size| size > maximum as u64)
        {
            return Err(FetchError::Oversized);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| transport_error("response body read", error))?
        {
            if chunk.len() > maximum - bytes.len() {
                return Err(FetchError::Oversized);
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

async fn retry_window_rejected(response: &mut reqwest::Response) -> bool {
    const MAX_ERROR_BYTES: usize = 4096;
    let mut bytes = Vec::new();
    while let Ok(Some(chunk)) = response.chunk().await {
        if chunk.len() > MAX_ERROR_BYTES - bytes.len() {
            return false;
        }
        bytes.extend_from_slice(&chunk);
    }
    #[derive(Deserialize)]
    struct Code {
        #[serde(rename = "errorCode", alias = "error_code")]
        code: String,
    }
    #[derive(Deserialize)]
    struct ProviderError {
        errors: Vec<Code>,
    }
    serde_json::from_slice::<ProviderError>(&bytes)
        .is_ok_and(|error| error.errors.iter().any(|item| item.code == "UDAPI1148"))
}

fn retry_after(value: &HeaderValue) -> Option<Duration> {
    let value = value.to_str().ok()?;
    let seconds = value.parse::<u64>().ok().or_else(|| {
        let date = DateTime::parse_from_rfc2822(value).ok()?;
        u64::try_from((date.to_utc() - chrono::Utc::now()).num_seconds().max(0)).ok()
    })?;
    Some(Duration::from_secs(seconds.clamp(1, 86_400)))
}

pub struct DailyRequest<'a> {
    pub instrument_key: &'a str,
    pub from: NaiveDate,
    pub through: NaiveDate,
}

impl DailyRequest<'_> {
    pub fn url(&self) -> Result<Url> {
        ensure!(
            within_months(self.from, self.through, 120),
            "invalid Upstox daily window"
        );
        historical_url(self.instrument_key, "days/1", self.from, self.through)
    }

    pub fn decode(&self, bytes: &[u8]) -> Result<Vec<Bar>> {
        self.url()?;
        let rows = candle_rows(bytes, MAX_DAILY_BODY)?;
        ensure!(
            rows.len() <= MAX_DAILY_ROWS,
            "Upstox candle row bound exceeded"
        );
        let mut by_date = BTreeMap::new();
        for row in rows {
            let (at, bar) = row.cash_bar(self.from, self.through)?;
            ensure!(
                at.time() == NaiveTime::MIN,
                "unverified Upstox daily timestamp"
            );
            if let Some(prior) = by_date.get(&bar.trading_date) {
                ensure!(prior == &bar, "conflicting Upstox daily candles");
            } else {
                by_date.insert(bar.trading_date, bar);
            }
        }
        Ok(by_date.into_values().collect())
    }
}

/// A quoted benchmark is a value series. An absent or zero Upstox quantity
/// field does not establish traded volume for a benchmark.
#[derive(Debug, PartialEq, Eq)]
pub struct BenchmarkDailyBar {
    pub date: NaiveDate,
    pub open: BigDecimal,
    pub high: BigDecimal,
    pub low: BigDecimal,
    pub close: BigDecimal,
    pub source_volume: Option<i64>,
}

pub struct BenchmarkDailyRequest<'a> {
    pub instrument_key: &'a str,
    pub from: NaiveDate,
    pub through: NaiveDate,
}

impl BenchmarkDailyRequest<'_> {
    pub fn url(&self) -> Result<Url> {
        let (segment, name) = self
            .instrument_key
            .split_once('|')
            .context("missing Upstox benchmark segment")?;
        ensure!(
            matches!(segment, "NSE_INDEX" | "BSE_INDEX")
                && !name.trim().is_empty()
                && name.len() <= 80
                && !name.chars().any(char::is_control)
                && !name.contains(['|', '/', '\\'])
                && (0..366).contains(&(self.through - self.from).num_days()),
            "invalid Upstox benchmark request"
        );
        let mut url = Url::parse("https://api.upstox.com/v3/historical-candle/")?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid benchmark endpoint"))?
            .pop_if_empty()
            .push(self.instrument_key)
            .push("days")
            .push("1")
            .push(&self.through.to_string())
            .push(&self.from.to_string());
        Ok(url)
    }

    pub fn decode(&self, bytes: &[u8]) -> Result<Vec<BenchmarkDailyBar>> {
        self.url()?;
        let rows = candle_rows(bytes, MAX_BODY)?;
        ensure!(rows.len() <= 732, "Upstox benchmark row bound exceeded");
        let mut bars = BTreeMap::new();
        for Candle(at, open, high, low, close, volume, interest) in rows {
            let date = at.date_naive();
            ensure!(
                at.offset().local_minus_utc() == 19_800
                    && at.time() == NaiveTime::MIN
                    && (self.from..=self.through).contains(&date)
                    && volume.is_none_or(|value| value >= 0)
                    && interest.is_none_or(|value| value == 0),
                "invalid Upstox benchmark time or quantity"
            );
            let (open, high, low, close) = (price(open)?, price(high)?, price(low)?, price(close)?);
            ensure!(
                low <= open && low <= close && high >= open && high >= close,
                "inconsistent Upstox benchmark OHLC"
            );
            let bar = BenchmarkDailyBar {
                date,
                open,
                high,
                low,
                close,
                source_volume: volume.filter(|value| *value > 0),
            };
            if let Some(prior) = bars.get(&date) {
                ensure!(prior == &bar, "conflicting Upstox benchmark candles");
            } else {
                bars.insert(date, bar);
            }
        }
        Ok(bars.into_values().collect())
    }
}

#[cfg(test)]
#[test]
fn benchmark_daily_accepts_absent_volume_without_weakening_cash_validation() {
    let date = NaiveDate::from_ymd_opt(2026, 8, 27).unwrap();
    let request = BenchmarkDailyRequest {
        instrument_key: "NSE_INDEX|Nifty 50",
        from: date,
        through: date,
    };
    let response=br#"{"status":"success","data":{"candles":[["2026-08-27T00:00:00+05:30",101.05,102.50,100.11,101.07,null,0]]}}"#;
    assert!(request.url().unwrap().as_str().contains("Nifty%2050"));
    let bars = request.decode(response).unwrap();
    assert_eq!(bars[0].source_volume, None);
    assert_eq!(bars[0].close.to_plain_string(), "101.07");
    let cash = DailyRequest {
        instrument_key: "NSE_EQ|INE002A01018",
        from: date,
        through: date,
    };
    assert!(cash.decode(response).is_err());
}

pub struct MinuteRequest<'a> {
    pub instrument_key: &'a str,
    pub from: NaiveDate,
    pub through: NaiveDate,
}

pub struct MinuteBar {
    pub at: DateTime<FixedOffset>,
    pub bar: Bar,
    pub response_row: usize,
}

#[test]
fn historical_requests_accept_a_calendar_month_and_a_decade() {
    let key = "NSE_EQ|INE002A01018";
    let mut monthly = MinuteRequest {
        instrument_key: key,
        from: "2024-02-01".parse().unwrap(),
        through: "2024-02-29".parse().unwrap(),
    };
    assert!(monthly.url().is_ok());
    monthly.through = "2024-03-01".parse().unwrap();
    assert!(monthly.url().is_err());

    let mut daily = DailyRequest {
        instrument_key: key,
        from: "2000-01-01".parse().unwrap(),
        through: "2009-12-31".parse().unwrap(),
    };
    assert!(daily.url().is_ok());
    daily.through = "2010-01-01".parse().unwrap();
    assert!(daily.url().is_err());
}

impl MinuteRequest<'_> {
    pub fn url(&self) -> Result<Url> {
        ensure!(
            within_months(self.from, self.through, 1),
            "invalid Upstox minute window"
        );
        historical_url(self.instrument_key, "minutes/1", self.from, self.through)
    }

    pub fn intraday_url(&self) -> Result<Url> {
        ensure!(
            self.from == self.through,
            "intraday capture must identify one trading date"
        );
        let (segment, isin) = cash_key(self.instrument_key)?;
        Ok(Url::parse(&format!(
            "https://api.upstox.com/v3/historical-candle/intraday/{segment}%7C{isin}/minutes/1"
        ))?)
    }

    pub fn decode(&self, bytes: &[u8]) -> Result<Vec<MinuteBar>> {
        self.url()?;
        let rows = candle_rows(bytes, MAX_MINUTE_BODY)?;
        let days = (self.through - self.from).num_days() as usize + 1;
        ensure!(
            rows.len() <= days * 1440,
            "Upstox minute row bound exceeded"
        );
        let mut by_time = BTreeMap::<_, MinuteBar>::new();
        for (response_row, row) in rows.into_iter().enumerate() {
            let (at, bar) = row.cash_bar(self.from, self.through)?;
            ensure!(
                at.second() == 0 && at.nanosecond() == 0,
                "unaligned Upstox minute"
            );
            if let Some(prior) = by_time.get(&at) {
                ensure!(prior.bar == bar, "conflicting Upstox minute candles");
            } else {
                by_time.insert(
                    at,
                    MinuteBar {
                        at,
                        bar,
                        response_row,
                    },
                );
            }
        }
        Ok(by_time.into_values().collect())
    }
}

fn historical_url(key: &str, channel: &str, from: NaiveDate, through: NaiveDate) -> Result<Url> {
    let (segment, isin) = cash_key(key)?;
    Ok(Url::parse(&format!(
        "https://api.upstox.com/v3/historical-candle/{segment}%7C{isin}/{channel}/{through}/{from}"
    ))?)
}

fn cash_key(key: &str) -> Result<(&str, &str)> {
    let (segment, isin) = key
        .split_once('|')
        .context("invalid Upstox instrument key")?;
    ensure!(
        matches!(segment, "NSE_EQ" | "BSE_EQ") && valid_isin(isin),
        "unsupported Upstox instrument key"
    );
    Ok((segment, isin))
}

pub(crate) fn cash_segment(segment: &str, exchange: &str) -> bool {
    matches!((segment, exchange), ("NSE_EQ", "NSE") | ("BSE_EQ", "BSE"))
}

pub(crate) fn cash_identity_matches(key: &str, segment: &str, isin: &str) -> bool {
    cash_key(key).is_ok_and(|parts| parts == (segment, isin))
}

fn candle_rows(bytes: &[u8], maximum: usize) -> Result<Vec<Candle<'_>>> {
    ensure!(bytes.len() <= maximum, "Upstox candle body exceeds bound");
    let response: Reply<'_> =
        serde_json::from_slice(bytes).context("invalid Upstox candle response")?;
    ensure!(response.status == "success", "Upstox candle request failed");
    Ok(response.data.context("missing Upstox candle data")?.candles)
}

#[derive(Deserialize)]
struct Reply<'a> {
    status: &'a str,
    #[serde(borrow)]
    data: Option<Data<'a>>,
}

#[derive(Deserialize)]
struct Data<'a> {
    #[serde(borrow)]
    candles: Vec<Candle<'a>>,
}

#[derive(Deserialize)]
struct Candle<'a>(
    DateTime<FixedOffset>,
    #[serde(borrow)] &'a RawValue,
    &'a RawValue,
    &'a RawValue,
    &'a RawValue,
    #[serde(default)] Option<i64>,
    #[serde(default)] Option<i64>,
);

impl Candle<'_> {
    fn cash_bar(self, from: NaiveDate, through: NaiveDate) -> Result<(DateTime<FixedOffset>, Bar)> {
        let Self(at, open, high, low, close, volume, interest) = self;
        let trading_date = at.date_naive();
        ensure!(
            at.offset().local_minus_utc() == 19_800 && (from..=through).contains(&trading_date),
            "Upstox candle has an invalid offset or sits outside the request window"
        );
        let volume = volume.context("missing cash candle volume")?;
        ensure!(
            volume >= 0 && interest == Some(0),
            "invalid cash candle quantity or derivative field"
        );
        let (open, high, low, close) = (price(open)?, price(high)?, price(low)?, price(close)?);
        ensure!(
            low <= open && low <= close && high >= open && high >= close,
            "inconsistent Upstox OHLC"
        );
        Ok((
            at,
            Bar {
                trading_date,
                open,
                high,
                low,
                close,
                volume,
            },
        ))
    }
}

fn price(raw: &RawValue) -> Result<BigDecimal> {
    let text = raw.get();
    let (whole, decimal) = text.split_once('.').unwrap_or((text, ""));
    ensure!(
        (1..=20).contains(&whole.len())
            && decimal.len() <= 18
            && whole
                .bytes()
                .chain(decimal.bytes())
                .all(|b| b.is_ascii_digit()),
        "non-exact Upstox price"
    );
    let value: BigDecimal = text.parse()?;
    ensure!(value > 0, "non-positive Upstox price");
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn cash_history_preserves_decimal_and_source_request_range() {
        let request = DailyRequest {
            instrument_key: "BSE_EQ|INE999A01015",
            from: "2026-08-26".parse().unwrap(),
            through: "2026-08-29".parse().unwrap(),
        };
        assert_eq!(
            request.url().unwrap().as_str(),
            "https://api.upstox.com/v3/historical-candle/BSE_EQ%7CINE999A01015/days/1/2026-08-29/2026-08-26"
        );
        let day = r#"["2026-08-29T00:00:00+05:30",7.000000000000000001,8.0,6.0,7.0,9223372036854775807,0]"#;
        let decode = |rows: &str| {
            request.decode(
                format!(r#"{{"status":"success","data":{{"candles":[{rows}]}}}}"#).as_bytes(),
            )
        };
        let result = decode(&format!("{day},{day}")).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].open.to_plain_string(), "7.000000000000000001");
        assert_eq!(result[0].volume, i64::MAX);
        assert!(
            decode(&format!(
                "{day},{}",
                day.replace("7.000000000000000001", "7.000000000000000002")
            ))
            .is_err()
        );
        assert!(decode(&day.replace("2026-08-29", "2026-08-30")).is_err());
        assert!(decode("").unwrap().is_empty());
        let denied = DailyRequest {
            instrument_key: "NSE_FO|200",
            ..request
        };
        assert!(denied.url().is_err());
    }

    #[tokio::test]
    async fn daily_transport_fences_credentials_bounds_and_rate_limit() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = listener.local_addr().unwrap();
        let request = DailyRequest {
            instrument_key: "BSE_EQ|INE999A01015",
            from: "2026-08-26".parse().unwrap(),
            through: "2026-08-29".parse().unwrap(),
        };
        let mut url = request.url().unwrap();
        url.set_scheme("http").unwrap();
        url.set_host(Some("127.0.0.1")).unwrap();
        url.set_port(Some(upstream.port())).unwrap();
        let candle = r#"{"status":"success","data":{"candles":[["2026-08-29T00:00:00+05:30",7.00001,8.0,6.0,7.0,12,0]]}}"#;
        let invalid_window = r#"{"status":"error","errors":[{"errorCode":"UDAPI1148","message":"private response detail"}]}"#;
        let replies = [
            format!("200 OK\r\nContent-Length: {}\r\n\r\n{candle}", candle.len()),
            format!(
                "302 Found\r\nLocation: http://{upstream}/credential-leak\r\nContent-Length: 0\r\n\r\n"
            ),
            "401 Unauthorized\r\nContent-Length: 0\r\n\r\n".to_owned(),
            format!("200 OK\r\nContent-Length: {}\r\n\r\n", MAX_DAILY_BODY + 1),
            format!(
                "400 Bad Request\r\nContent-Length: {}\r\n\r\n{invalid_window}",
                invalid_window.len()
            ),
            "429 Too Many Requests\r\nRetry-After: 30\r\nContent-Length: 0\r\n\r\n".to_owned(),
        ];
        let mock = tokio::spawn(async move {
            for reply in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                loop {
                    bytes.push(socket.read_u8().await.unwrap());
                    assert!(bytes.len() < 4096);
                    if bytes.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                let received = String::from_utf8(bytes).unwrap();
                assert!(received.starts_with("GET /v3/historical-candle/BSE_EQ%7CINE999A01015/days/1/2026-08-29/2026-08-26 HTTP/1.1\r\n"));
                assert!(received.contains("\r\nauthorization: Bearer offline-marker\r\n"));
                socket
                    .write_all(format!("HTTP/1.1 {reply}").as_bytes())
                    .await
                    .unwrap();
            }
        });
        let client = HistoricalClient::with_client(
            HistoricalClient::builder().build().unwrap(),
            "offline-marker",
        )
        .unwrap();
        let bars = client.fetch(&request, url.clone()).await.unwrap();
        assert_eq!(bars[0].open.to_plain_string(), "7.00001");
        assert!(matches!(
            client.fetch(&request, url.clone()).await,
            Err(FetchError::Cooldown(_))
        ));
        let next = || async {
            tokio::time::sleep(Duration::from_millis(220)).await;
            client.fetch(&request, url.clone()).await
        };
        assert!(matches!(
            next().await,
            Err(FetchError::Response(StatusCode::FOUND))
        ));
        assert!(matches!(
            next().await,
            Err(FetchError::Response(StatusCode::UNAUTHORIZED))
        ));
        assert!(matches!(next().await, Err(FetchError::Oversized)));
        let Err(error) = next().await else {
            panic!("accepted invalid historical date range")
        };
        assert!(matches!(
            error,
            FetchError::HistoricalWindowRejected(StatusCode::BAD_REQUEST)
        ));
        assert!(!error.to_string().contains("private response detail"));
        assert!(
            matches!(next().await,Err(FetchError::Cooldown(value)) if value==Duration::from_secs(30))
        );
        assert!(
            matches!(client.fetch(&request,url).await,Err(FetchError::Cooldown(value)) if value>Duration::from_secs(29))
        );
        mock.await.unwrap();
    }

    #[tokio::test]
    async fn a_partial_historical_response_reports_a_body_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "http://{}/private",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let upstream = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
                .await
                .unwrap();
            std::future::pending::<()>().await;
        });
        let client = HistoricalClient::with_client(
            HistoricalClient::builder()
                .timeout(Duration::from_millis(500))
                .build()
                .unwrap(),
            "private-token",
        )
        .unwrap();
        let error = client.get(url, 100, true).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Upstox response body read failed (timeout)"
        );
        upstream.abort();
    }
}
#[test]
fn minute_history_keeps_exact_decimals_time_and_original_row_locator() {
    let date = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
    let request = MinuteRequest {
        instrument_key: "NSE_EQ|INE002A01018",
        from: date,
        through: date,
    };
    let raw = br#"{"status":"success","data":{"candles":[["2026-12-01T09:16:00+05:30",1380.01,1380.02,1380,1380.02,100,0],["2026-12-01T09:15:00+05:30",1379.99,1380.01,1379.98,1380.01,101,0]]}}"#;
    let rows = request.decode(raw).unwrap();
    assert_eq!(rows[0].response_row, 1);
    assert_eq!(
        rows[0].at.to_utc().to_rfc3339(),
        "2026-12-01T03:45:00+00:00"
    );
    assert_eq!(rows[0].bar.close, "1380.01".parse::<BigDecimal>().unwrap());
    assert_eq!(rows[0].bar.volume, 101);
    let input = std::str::from_utf8(raw).unwrap();
    for (before, after) in [
        ("09:15:00", "09:15:01"),
        ("+05:30", "+00:00"),
        ("2026-12-01", "2026-12-02"),
        ("09:16:00", "09:15:00"),
        (",101,0", ",101,1"),
    ] {
        assert!(
            request
                .decode(input.replace(before, after).as_bytes())
                .is_err()
        );
    }
}
