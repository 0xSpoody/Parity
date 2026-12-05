use std::{
    collections::VecDeque,
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDate};
use reqwest::header::{AUTHORIZATION, HeaderValue, RETRY_AFTER};
use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};

const ORIGIN: &str = "https://api.tejhq.dev";
const MAX_BODY: usize = 8 * 1024 * 1024;
const DAY_MS: u64 = 86_400_000;
const MIN_SPACING_MS: u64 = 2_100;
const REQUEST_BUDGET: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Exchange {
    Nse,
    Bse,
}

impl Exchange {
    fn path(self) -> &'static str {
        match self {
            Self::Nse => "nse",
            Self::Bse => "bse",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryKind {
    Raw,
    Adjusted,
    Delivery,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Request {
    History(HistoryKind, Exchange, String, NaiveDate, NaiveDate),
    Snapshot(Exchange, NaiveDate),
    Actions(String),
    Symbols(Exchange, String),
    Status,
}

impl Request {
    fn url(&self) -> Result<reqwest::Url> {
        let mut url = reqwest::Url::parse(ORIGIN)?;
        let symbol = |value: &str| {
            ensure!(
                !value.is_empty()
                    && value.len() <= 64
                    && value.bytes().all(|ch| ch.is_ascii_uppercase()
                        || ch.is_ascii_digit()
                        || b"&-._".contains(&ch))
                    && !matches!(value, "." | ".."),
                "invalid TejHQ cash-market symbol"
            );
            Ok(())
        };
        let mut query = Vec::new();
        {
            let mut path = url.path_segments_mut().expect("fixed HTTPS origin");
            path.push("v1");
            match self {
                Self::History(kind, exchange, value, start, end) => {
                    symbol(value)?;
                    ensure!(
                        start <= end && (*end - *start).num_days() < 366,
                        "TejHQ history requires an inclusive window of at most 366 days"
                    );
                    let name = match kind {
                        HistoryKind::Raw => "ohlcv",
                        HistoryKind::Adjusted => "adjusted",
                        HistoryKind::Delivery => "delivery",
                    };
                    path.extend([name, exchange.path(), value]);
                    query.extend([("from", start.to_string()), ("to", end.to_string())]);
                }
                Self::Snapshot(exchange, date) => {
                    path.extend(["snapshot", exchange.path()]);
                    query.push(("date", date.to_string()));
                }
                Self::Actions(value) => {
                    symbol(value)?;
                    path.extend(["actions", value]);
                }
                Self::Symbols(exchange, isin) => {
                    ensure!(crate::input::valid_isin(isin), "invalid ISIN");
                    path.extend(["symbols", exchange.path()]);
                    query.push(("isin", isin.clone()));
                }
                Self::Status => {
                    path.push("status");
                }
            }
        }
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        Ok(url)
    }

    fn keyed(&self) -> bool {
        matches!(
            self,
            Self::History(HistoryKind::Adjusted | HistoryKind::Delivery, ..) | Self::Symbols(..)
        )
    }
}

#[derive(Deserialize)]
struct Ohlcv {
    date: NaiveDate,
    open: Number,
    high: Number,
    low: Number,
    close: Number,
    volume: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub struct DailyBar {
    pub date: NaiveDate,
    pub open: BigDecimal,
    pub high: BigDecimal,
    pub low: BigDecimal,
    pub close: BigDecimal,
    pub volume: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub struct AdjustedClose {
    pub date: NaiveDate,
    pub close: BigDecimal,
    pub factor: BigDecimal,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Delivery {
    pub date: NaiveDate,
    pub volume: u64,
    pub quantity: u64,
    pub percent: Option<BigDecimal>,
}

pub struct Snapshot {
    pub exchange: Exchange,
    pub date: NaiveDate,
    rows: Vec<Value>,
}

impl Snapshot {
    pub fn row_count(&self) -> usize {
        self.rows.len()
    }

    /// A symbol history request cannot attest the security or trading series.
    /// Use the dated venue snapshot only after resolving the canonical listing.
    pub fn cash_bar(&self, symbol: &str, series: &str, isin: &str) -> Result<Option<DailyBar>> {
        ensure!(crate::input::valid_isin(isin), "invalid ISIN");
        let mut matches = self.rows.iter().filter(|row| {
            row.get("symbol").and_then(Value::as_str) == Some(symbol)
                && row.get("series").and_then(Value::as_str) == Some(series)
        });
        let Some(row) = matches.next() else {
            return Ok(None);
        };
        ensure!(matches.next().is_none(), "ambiguous TejHQ snapshot listing");
        ensure!(
            row.get("isin").and_then(Value::as_str) == Some(isin),
            "TejHQ snapshot listing ISIN mismatch"
        );
        #[derive(Deserialize)]
        struct Prices {
            open: Number,
            high: Number,
            low: Number,
            close: Number,
            volume: u64,
        }
        let prices = Prices::deserialize(row)
            .map_err(|_| anyhow::anyhow!("invalid TejHQ snapshot OHLCV"))?;
        let bar = DailyBar::try_from(Ohlcv {
            date: self.date,
            open: prices.open,
            high: prices.high,
            low: prices.low,
            close: prices.close,
            volume: prices.volume,
        })?;
        Ok(Some(bar))
    }
}

pub enum Payload {
    Raw(Vec<DailyBar>),
    Adjusted(Vec<AdjustedClose>),
    Delivery(Vec<Delivery>),
    Snapshot(Snapshot),
    Actions(Vec<Value>),
    Symbols(Vec<Value>),
    Status(NaiveDate),
}

impl Payload {
    pub fn row_count(&self) -> usize {
        match self {
            Self::Raw(rows) => rows.len(),
            Self::Adjusted(rows) => rows.len(),
            Self::Delivery(rows) => rows.len(),
            Self::Snapshot(snapshot) => snapshot.row_count(),
            Self::Actions(rows) | Self::Symbols(rows) => rows.len(),
            Self::Status(_) => 1,
        }
    }
}

fn decimal(number: &Number) -> Result<BigDecimal> {
    let text = number.to_string();
    let exponent = text
        .split_once(['e', 'E'])
        .map(|(_, exponent)| exponent.parse::<i16>())
        .transpose()?
        .unwrap_or_default();
    ensure!(
        text.len() <= 64 && (-38..=38).contains(&exponent),
        "out-of-bounds decimal"
    );
    Ok(text.parse()?)
}

impl TryFrom<Ohlcv> for DailyBar {
    type Error = anyhow::Error;

    fn try_from(row: Ohlcv) -> Result<Self> {
        let open = decimal(&row.open)?;
        let high = decimal(&row.high)?;
        let low = decimal(&row.low)?;
        let close = decimal(&row.close)?;
        ensure!(
            low <= open && open <= high && low <= close && close <= high && low > 0,
            "invalid cash-market OHLC"
        );
        Ok(Self {
            date: row.date,
            open,
            high,
            low,
            close,
            volume: row.volume,
        })
    }
}

#[derive(Deserialize)]
struct Envelope {
    data: Vec<Value>,
    meta: Meta,
}

#[derive(Deserialize)]
struct Meta {
    count: usize,
    exchange: Option<String>,
    symbol: Option<String>,
    isin: Option<String>,
    date: Option<NaiveDate>,
    from: Option<NaiveDate>,
    to: Option<NaiveDate>,
}

pub fn decode(request: &Request, bytes: &[u8]) -> Result<Payload> {
    fn malformed(_: serde_json::Error) -> anyhow::Error {
        anyhow::anyhow!("unexpected TejHQ response schema")
    }
    if *request == Request::Status {
        #[derive(Deserialize)]
        struct Status {
            trading_date: NaiveDate,
        }
        return Ok(Payload::Status(
            serde_json::from_slice::<Status>(bytes)
                .map_err(malformed)?
                .trading_date,
        ));
    }
    let Envelope { data, meta } = serde_json::from_slice(bytes).map_err(malformed)?;
    ensure!(data.len() == meta.count, "TejHQ response count mismatch");
    let check_exchange = |expected: Exchange| {
        ensure!(
            meta.exchange
                .as_deref()
                .is_some_and(|actual| actual.eq_ignore_ascii_case(expected.path())),
            "TejHQ exchange mismatch"
        );
        Ok(())
    };
    match request {
        Request::History(kind, exchange, symbol, from, to) => {
            check_exchange(*exchange)?;
            ensure!(
                meta.symbol.as_ref() == Some(symbol)
                    && meta.from == Some(*from)
                    && meta.to == Some(*to)
                    && data.len() <= 366,
                "TejHQ date or symbol scope mismatch"
            );
            let mut dates = Vec::with_capacity(data.len());
            for row in &data {
                #[derive(Deserialize)]
                struct Dated {
                    date: NaiveDate,
                }
                let date = Dated::deserialize(row).map_err(malformed)?.date;
                ensure!(
                    (*from..=*to).contains(&date),
                    "TejHQ returned an out-of-window date"
                );
                dates.push(date);
            }
            dates.sort_unstable();
            ensure!(
                !dates.windows(2).any(|pair| pair[0] == pair[1]),
                "ambiguous TejHQ daily rows for the same symbol and date"
            );
            match kind {
                HistoryKind::Raw => {
                    let mut bars = data
                        .into_iter()
                        .map(|row| Ohlcv::deserialize(row).map_err(malformed)?.try_into())
                        .collect::<Result<Vec<DailyBar>>>()?;
                    bars.sort_unstable_by_key(|row| row.date);
                    Ok(Payload::Raw(bars))
                }
                HistoryKind::Adjusted => {
                    #[derive(Deserialize)]
                    struct Row {
                        date: NaiveDate,
                        adj_close: Number,
                        adj_factor_cumulative: Number,
                    }
                    let mut rows = data
                        .into_iter()
                        .map(|row| {
                            let row = Row::deserialize(row).map_err(malformed)?;
                            let close = decimal(&row.adj_close)?;
                            let factor = decimal(&row.adj_factor_cumulative)?;
                            ensure!(close > 0 && factor > 0, "invalid adjusted close or factor");
                            Ok(AdjustedClose {
                                date: row.date,
                                close,
                                factor,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    rows.sort_unstable_by_key(|row| row.date);
                    Ok(Payload::Adjusted(rows))
                }
                HistoryKind::Delivery => {
                    #[derive(Deserialize)]
                    struct Row {
                        date: NaiveDate,
                        volume: u64,
                        delivery_qty: u64,
                        delivery_pct: Option<Number>,
                    }
                    let mut rows = data
                        .into_iter()
                        .map(|row| {
                            let row = Row::deserialize(row).map_err(malformed)?;
                            let percent = row.delivery_pct.as_ref().map(decimal).transpose()?;
                            ensure!(
                                row.delivery_qty <= row.volume
                                    && percent.as_ref().is_none_or(|n| *n >= 0 && *n <= 100),
                                "invalid delivery quantity or percentage"
                            );
                            Ok(Delivery {
                                date: row.date,
                                volume: row.volume,
                                quantity: row.delivery_qty,
                                percent,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    rows.sort_unstable_by_key(|row| row.date);
                    Ok(Payload::Delivery(rows))
                }
            }
        }
        Request::Snapshot(exchange, date) => {
            check_exchange(*exchange)?;
            ensure!(meta.date == Some(*date), "TejHQ snapshot date mismatch");
            Ok(Payload::Snapshot(Snapshot {
                exchange: *exchange,
                date: *date,
                rows: data,
            }))
        }
        Request::Actions(symbol) => {
            ensure!(
                meta.symbol.as_ref() == Some(symbol),
                "TejHQ action symbol mismatch"
            );
            Ok(Payload::Actions(data))
        }
        Request::Symbols(exchange, isin) => {
            check_exchange(*exchange)?;
            ensure!(
                meta.isin.as_ref() == Some(isin)
                    && data
                        .iter()
                        .all(|row| row.get("isin").and_then(Value::as_str) == Some(isin)),
                "TejHQ symbol history ISIN mismatch"
            );
            Ok(Payload::Symbols(data))
        }
        Request::Status => unreachable!(),
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Quota {
    public: Vec<u64>,
    keyed: Vec<u64>,
    next_ms: u64,
}

impl Quota {
    fn reserve(&mut self, now: u64, keyed: bool) -> Result<()> {
        ensure!(
            now >= self.next_ms,
            "TejHQ request spacing or provider cooldown is active"
        );
        let (recent, limit) = if keyed {
            (&mut self.keyed, 1_000)
        } else {
            (&mut self.public, 500)
        };
        recent.retain(|sample| sample.saturating_add(DAY_MS) > now);
        ensure!(
            recent.len() < limit,
            "TejHQ local rolling daily request allowance exhausted"
        );
        recent.push(now);
        self.next_ms = now.saturating_add(MIN_SPACING_MS);
        Ok(())
    }
}

struct State {
    quota: Quota,
    cache: VecDeque<(Request, Instant, Arc<Response>)>,
}

pub struct Response {
    pub payload: Payload,
    pub bytes: usize,
    pub elapsed: Duration,
}

pub struct Client {
    http: reqwest::Client,
    bearer: Option<HeaderValue>,
    quota_path: PathBuf,
    _lease: File,
    state: tokio::sync::Mutex<State>,
}

fn wall_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

fn retry_after(header: Option<&HeaderValue>, now: u64) -> u64 {
    let value = header.and_then(|value| value.to_str().ok());
    if let Some(seconds) = value.and_then(|s| s.parse::<u64>().ok()) {
        return now
            .saturating_add(seconds.saturating_mul(1_000))
            .max(now + MIN_SPACING_MS);
    }
    if let Some(time) = value.and_then(|s| DateTime::parse_from_rfc2822(s).ok()) {
        return u64::try_from(time.timestamp_millis())
            .unwrap_or_default()
            .max(now + MIN_SPACING_MS);
    }
    now + 60_000
}

impl Client {
    pub fn open(directory: &Path, api_key: Option<&str>) -> Result<Self> {
        let bearer = api_key
            .map(|key| {
                ensure!(
                    key.starts_with("tej_live_")
                        && key.len() <= 256
                        && key.bytes().all(|ch| ch.is_ascii_graphic()),
                    "invalid TejHQ key format"
                );
                let mut header =
                    HeaderValue::from_str(&zeroize::Zeroizing::new(format!("Bearer {key}")))
                        .map_err(|_| anyhow::anyhow!("invalid TejHQ credential header"))?;
                header.set_sensitive(true);
                Ok(header)
            })
            .transpose()?;
        fs::create_dir_all(directory)?;
        let lease = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join("tejhq.lock"))?;
        lease
            .try_lock()
            .context("TejHQ quota directory is already in use")?;
        let quota_path = directory.join("tejhq-quota.json");
        let quota = match File::open(&quota_path) {
            Ok(file) => {
                let mut bytes = Vec::new();
                file.take(64 * 1024 + 1).read_to_end(&mut bytes)?;
                ensure!(bytes.len() <= 64 * 1024, "invalid TejHQ quota ledger size");
                serde_json::from_slice(&bytes).context("invalid TejHQ quota ledger")?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Quota::default(),
            Err(error) => return Err(error.into()),
        };
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(4))
            .timeout(Duration::from_secs(12))
            .build()?;
        Ok(Self {
            http,
            bearer,
            quota_path,
            _lease: lease,
            state: tokio::sync::Mutex::new(State {
                quota,
                cache: VecDeque::new(),
            }),
        })
    }

    fn save_quota(&self, quota: &Quota) -> Result<()> {
        let mut file =
            tempfile::NamedTempFile::new_in(self.quota_path.parent().expect("quota directory"))?;
        serde_json::to_writer(file.as_file_mut(), quota)?;
        file.as_file().sync_all()?;
        file.persist(&self.quota_path)?;
        Ok(())
    }

    pub async fn fetch(&self, request: &Request) -> Result<Arc<Response>> {
        let url = request.url()?;
        let bearer = if request.keyed() {
            Some(
                self.bearer
                    .as_ref()
                    .context("TejHQ free API key required")?,
            )
        } else {
            None
        };
        // One upstream request can run at a time. Bound callers waiting for that
        // connection and share completed responses with duplicate callers.
        let mut state = tokio::time::timeout(Duration::from_secs(4), self.state.lock())
            .await
            .context("TejHQ request lane busy")?;
        state.cache.retain(|(_, until, _)| *until > Instant::now());
        if let Some((_, _, response)) = state.cache.iter().find(|(cached, ..)| cached == request) {
            return Ok(response.clone());
        }
        for attempt in 0..2 {
            let now = wall_ms()?;
            let delay = state.quota.next_ms.saturating_sub(now);
            ensure!(delay <= MIN_SPACING_MS, "TejHQ provider cooldown is active");
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            state.quota.reserve(wall_ms()?, bearer.is_some())?;
            self.save_quota(&state.quota)?;
            let mut get = self.http.get(url.clone());
            if let Some(header) = bearer {
                get = get.header(AUTHORIZATION, header.clone());
            }
            let started = Instant::now();
            let response = get.send().await;
            let retry = match &response {
                Ok(response) => matches!(response.status().as_u16(), 502..=504),
                Err(error) => error.is_timeout() || error.is_connect(),
            };
            if attempt == 0 && retry {
                continue;
            }
            let mut response = response.map_err(|_| anyhow::anyhow!("TejHQ request failed"))?;
            let status = response.status();
            if status.as_u16() == 429 {
                state.quota.next_ms = retry_after(response.headers().get(RETRY_AFTER), wall_ms()?);
                self.save_quota(&state.quota)?;
                bail!("TejHQ returned HTTP 429. Wait for the provider cooldown");
            }
            ensure!(
                status.is_success(),
                "TejHQ returned HTTP {}",
                status.as_u16()
            );
            ensure!(
                response
                    .content_length()
                    .is_none_or(|size| size <= MAX_BODY as u64),
                "TejHQ response exceeds the byte limit"
            );
            let mut bytes = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| anyhow::anyhow!("TejHQ response body unavailable"))?
            {
                ensure!(
                    bytes.len() + chunk.len() <= MAX_BODY,
                    "TejHQ response exceeds the byte limit"
                );
                bytes.extend_from_slice(&chunk);
            }
            let elapsed = started.elapsed();
            let payload = decode(request, &bytes)?;
            if state.cache.len() == REQUEST_BUDGET {
                state.cache.pop_front();
            }
            let response = Arc::new(Response {
                payload,
                bytes: bytes.len(),
                elapsed,
            });
            state.cache.push_back((
                request.clone(),
                Instant::now() + Duration::from_secs(30),
                response.clone(),
            ));
            return Ok(response);
        }
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RAW: &str = r#"{"data":[{"date":"2026-11-27","open":90071992547409.01,"high":90071992547409.03,"low":90071992547409.01,"close":90071992547409.02,"volume":9007199254740993}],"meta":{"count":1,"exchange":"NSE","symbol":"SYNTHETIC","from":"2026-11-27","to":"2026-11-27"}}"#;

    fn request(kind: HistoryKind) -> Request {
        let day = NaiveDate::from_ymd_opt(2026, 11, 27).unwrap();
        Request::History(kind, Exchange::Nse, "SYNTHETIC".into(), day, day)
    }

    #[test]
    fn raw_preserves_decimal_lexemes_and_large_volume() {
        let result = decode(&request(HistoryKind::Raw), RAW.as_bytes()).unwrap();
        let Payload::Raw(rows) = result else {
            panic!("expected raw series")
        };
        assert_eq!(rows[0].close.to_string(), "90071992547409.02");
        assert_eq!(rows[0].volume, 9_007_199_254_740_993);
        assert!(decode(&request(HistoryKind::Adjusted), RAW.as_bytes()).is_err());
    }

    #[test]
    fn rejects_date_venue_and_row_conflicts() {
        let query = request(HistoryKind::Raw);
        assert!(decode(&query, RAW.replace("NSE", "BSE").as_bytes()).is_err());
        assert!(
            decode(
                &query,
                RAW.replacen("2026-11-27", "2026-11-26", 1).as_bytes()
            )
            .is_err()
        );
        let bounded = RAW.split_once("],\"meta\"").unwrap().0;
        let row = bounded.strip_prefix("{\"data\":[").unwrap();
        let duplicates = RAW
            .replace(row, &format!("{row},{row}"))
            .replace("\"count\":1", "\"count\":2");
        assert!(decode(&query, duplicates.as_bytes()).is_err());
        assert!(decode(&query, RAW.replace("90071992547409.03", "1e400").as_bytes()).is_err());
    }

    #[test]
    fn fixed_origins_and_credential_routing() {
        assert_eq!(
            request(HistoryKind::Raw).url().unwrap().host_str(),
            Some("api.tejhq.dev")
        );
        assert!(!request(HistoryKind::Raw).keyed());
        assert!(request(HistoryKind::Delivery).keyed());
        assert!(Request::Actions("BAD/ITEM".into()).url().is_err());
        assert!(Request::Actions(".".into()).url().is_err());
        assert!(
            Request::Symbols(Exchange::Nse, "invalid".into())
                .url()
                .is_err()
        );
    }

    #[test]
    fn snapshot_requires_unique_series_and_matching_isin() {
        let row = serde_json::json!({"symbol":"SYNTHETIC","series":"EQ","isin":"INE002A01018",
            "open":10,"high":11,"low":9,"close":11,"volume":1});
        let other = serde_json::json!({"symbol":"SYNTHETIC","series":"BE","isin":"INE002A01018"});
        let mut snapshot = Snapshot {
            exchange: Exchange::Nse,
            date: NaiveDate::from_ymd_opt(2026, 11, 27).unwrap(),
            rows: vec![row.clone(), other],
        };
        assert_eq!(
            snapshot
                .cash_bar("SYNTHETIC", "EQ", "INE002A01018")
                .unwrap()
                .unwrap()
                .volume,
            1
        );
        assert!(
            snapshot
                .cash_bar("SYNTHETIC", "EQ", "INE009A01021")
                .is_err()
        );
        assert!(
            snapshot
                .cash_bar("SYNTHETIC", "SM", "INE002A01018")
                .unwrap()
                .is_none()
        );
        snapshot.rows.push(row);
        assert!(
            snapshot
                .cash_bar("SYNTHETIC", "EQ", "INE002A01018")
                .is_err()
        );
    }

    #[test]
    fn quotas_and_cooldown_bound_each_admission() {
        let start = 1_000;
        let mut quota = Quota::default();
        for index in 0..500 {
            let next = start + index * MIN_SPACING_MS;
            quota.reserve(next, false).unwrap();
            assert!(quota.reserve(next + 1, true).is_err());
        }
        let next = start + 500 * MIN_SPACING_MS;
        assert!(quota.reserve(next, false).is_err());
        for index in 0..1_000 {
            quota.reserve(next + index * MIN_SPACING_MS, true).unwrap();
        }
        assert!(quota.reserve(next + 1_000 * MIN_SPACING_MS, true).is_err());
        assert!(quota.reserve(start + DAY_MS, false).is_ok());
        assert_eq!(
            retry_after(Some(&HeaderValue::from_static("120")), 10_000),
            130_000
        );
        assert_eq!(retry_after(None, 10_000), 70_000);
    }
}
