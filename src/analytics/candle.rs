use std::{fmt, sync::Arc};

use chrono::{DateTime, NaiveDate, Utc};
use uuid::Uuid;

use crate::market_data::{Binding, Precision, Quote, Source, Times};

use super::{Calendar, Interval, SessionKind, Timeframe};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Calendar,
    Closed,
    MissingTime,
    InvalidValue,
    InvalidScope,
    Duplicate,
    Conflict,
    TooLate,
    Unresolved,
    Overflow,
    Limit,
    StaleCursor,
    Unsupported,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Method {
    Trades,
    LastPrice,
    Index,
    Reference,
    ProviderHistory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clock {
    Exchange,
    ExchangeOrProvider,
    ExchangeOrReception,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub enum TimeQuality {
    Exchange,
    Provider,
    Reception,
}

impl Clock {
    pub(crate) fn resolve(self, times: Times) -> Result<(DateTime<Utc>, TimeQuality)> {
        if let Some(exchange) = times.exchange {
            return Ok((exchange, TimeQuality::Exchange));
        }
        match self {
            Self::Exchange => Err(Error::MissingTime),
            Self::ExchangeOrProvider => times
                .provider
                .map(|t| (t, TimeQuality::Provider))
                .ok_or(Error::MissingTime),
            Self::ExchangeOrReception => Ok(times
                .provider
                .map_or((times.received_utc, TimeQuality::Reception), |t| {
                    (t, TimeQuality::Provider)
                })),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct SeriesKey {
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub source: Source,
    pub method: Method,
    pub calendar: Uuid,
    pub calendar_revision: u32,
    pub session_kind: SessionKind,
    /// Stable evidence-backed specification identity supplied by the host.
    pub specification: Uuid,
    pub price_scale: u8,
    pub quantity_scale: u8,
}

#[derive(Clone)]
pub struct SeriesConfig {
    pub binding: Binding,
    pub connection: Uuid,
    pub calendar: Arc<Calendar>,
    pub session_kind: SessionKind,
    pub specification: Uuid,
    pub method: Method,
    pub clock: Clock,
    /// Explicit assertion that the source can evidence uninterrupted trades.
    pub complete_trades: bool,
    pub minimum_seconds: u32,
    pub frames: Vec<Timeframe>,
}
impl SeriesConfig {
    pub(crate) fn identity(&self) -> SeriesKey {
        SeriesKey {
            instrument: self.binding.instrument,
            listing: self.binding.listing,
            source: self.binding.source,
            method: self.method,
            calendar: self.calendar.id,
            calendar_revision: self.calendar.revision,
            session_kind: self.session_kind,
            specification: self.specification,
            price_scale: self.binding.precision.price_scale,
            quantity_scale: self.binding.precision.quantity_scale,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SeriesId {
    pub(crate) engine: Uuid,
    pub(crate) slot: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EventId {
    pub connection: Uuid,
    pub number: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Value {
    Trade {
        price: i64,
        quantity: i64,
    },
    /// Last-price observations only. A cumulative reading is optional.
    Observed {
        price: Option<i64>,
        cumulative: Option<i64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Input {
    pub id: EventId,
    pub times: Times,
    pub trading_date: NaiveDate,
    pub value: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Ohlc {
    pub open: i64,
    pub high: i64,
    pub low: i64,
    pub close: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Volume {
    /// Exact attributable quantity. Some(0) is an established zero.
    pub confirmed: Option<i128>,
    pub complete: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Phase {
    Active,
    Provisional,
    Final,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Quality {
    pub time: TimeQuality,
    pub complete: bool,
    pub corrected: bool,
    pub unresolved: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Candle {
    pub interval: Interval,
    pub prices: Ohlc,
    pub volume: Volume,
    pub observations: u64,
    pub trade_count: Option<u64>,
    pub phase: Phase,
    pub revision: u64,
    pub quality: Quality,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum GapKind {
    Disconnected,
    InvalidState,
    Unavailable,
    InputLoss,
    UnattributedVolume,
    Unresolved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Gap {
    pub from: DateTime<Utc>,
    pub until: DateTime<Utc>,
    pub kind: GapKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmptyInterval {
    Closed,
    NoObservations,
    NoTrades,
    Gap(GapKind),
    OutsideRetention,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct CandleKey {
    pub series: SeriesKey,
    pub frame: Timeframe,
    pub start: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Notice {
    Active(CandleKey, Candle),
    Completed(CandleKey, Candle),
    Corrected(CandleKey, Option<Candle>, u64),
    Reset(SeriesKey),
    Gap(SeriesKey, Gap),
    Stale(SeriesKey),
}

/// A snapshot is copied from one series under a read lock.
#[derive(Debug)]
pub struct Batch {
    pub series: SeriesKey,
    pub frame: Timeframe,
    pub edition: u64,
    pub stale: bool,
    pub candles: Vec<Candle>,
    pub gaps: Vec<Gap>,
    pub gaps_truncated: bool,
    pub next: Option<Cursor>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cursor {
    pub(crate) series: SeriesId,
    pub(crate) frame: Timeframe,
    pub(crate) edition: u64,
    pub(crate) before: DateTime<Utc>,
    pub(crate) start: DateTime<Utc>,
    pub(crate) end: DateTime<Utc>,
}

/// Store each revision idempotently by (key, revision), including tombstones.
/// An implementation must acknowledge batches only at its documented durability boundary.
pub trait HistoricalStore {
    type Failure;
    fn store(&mut self, revisions: &[HistoricalRevision])
    -> std::result::Result<(), Self::Failure>;
    fn range(
        &mut self,
        series: SeriesKey,
        frame: Timeframe,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        limit: usize,
    ) -> std::result::Result<Vec<HistoricalRevision>, Self::Failure>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HistoricalRevision {
    pub key: CandleKey,
    pub revision: u64,
    pub value: Option<Candle>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketStats {
    pub last: Option<i64>,
    pub previous_close: Option<i64>,
    pub change: Option<i128>,
    /// Exact ratio. Multiply by 100 when formatting a percentage.
    pub change_ratio: Option<(i128, i64)>,
    pub open: Option<i64>,
    pub high: Option<i64>,
    pub low: Option<i64>,
    pub volume: Option<i64>,
    pub interest: Option<i64>,
    pub precision: Precision,
    pub fresh: bool,
}

impl MarketStats {
    pub fn from_quote(quote: Quote) -> Self {
        let close = quote.statistics.previous_close;
        let last = quote.last_price;
        let change = last.zip(close).map(|(a, b)| i128::from(a) - i128::from(b));
        let ratio = change.zip(close.filter(|c| *c > 0));
        Self {
            last,
            previous_close: close,
            change,
            change_ratio: ratio,
            open: quote.statistics.open,
            high: quote.statistics.high,
            low: quote.statistics.low,
            volume: quote.volume,
            interest: quote.open_interest,
            precision: quote.precision,
            fresh: quote.last_price_fresh,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Breadth {
    pub advancing: usize,
    pub declining: usize,
    pub unchanged: usize,
    pub unavailable: usize,
}
impl Breadth {
    /// Pass exactly one scoped observation or absence per member of the declared universe.
    pub fn count(universe: impl IntoIterator<Item = Option<MarketStats>>) -> Self {
        let mut result = Self::default();
        for entry in universe {
            match entry.filter(|x| x.fresh).and_then(|x| x.change) {
                Some(x) if x > 0 => result.advancing += 1,
                Some(x) if x < 0 => result.declining += 1,
                Some(_) => result.unchanged += 1,
                None => result.unavailable += 1,
            }
        }
        result
    }
}
