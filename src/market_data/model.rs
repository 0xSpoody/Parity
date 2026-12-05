use std::time::Instant;

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_DEPTH: usize = 64;
pub const MAX_CHANGES: usize = 16;
pub const MAX_SUBSCRIPTIONS: usize = 300_000;
pub const MAX_FRAME: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    AccessDenied,
    UnknownIdentifier,
    Ambiguous,
    Unsupported,
    Expired,
    Unresolved,
    StaleCatalog,
    InvalidNumber,
    InvalidTimestamp,
    InvalidSequence,
    InvalidBook,
    InvalidSession,
    Duplicate,
    OutOfOrder,
    StaleConnection,
    StaleSubscription,
    RecoveryRequired,
    Limit,
    Malformed,
    Overload,
    Timeout,
    Closed,
}

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Fault {}
pub type Result<T> = std::result::Result<T, Fault>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Decimal {
    pub coefficient: i128,
    pub scale: u8,
}

impl Decimal {
    pub const fn new(coefficient: i128, scale: u8) -> Self {
        Self { coefficient, scale }
    }

    pub fn at(self, scale: u8) -> Result<i64> {
        if self.scale > 18 || scale > 18 {
            return Err(Fault::InvalidNumber);
        }
        let factor = 10_i128.pow(u32::from(scale.abs_diff(self.scale)));
        let number = if scale >= self.scale {
            self.coefficient
                .checked_mul(factor)
                .ok_or(Fault::InvalidNumber)?
        } else {
            if self.coefficient % factor != 0 {
                return Err(Fault::InvalidNumber);
            }
            self.coefficient / factor
        };
        number.try_into().map_err(|_| Fault::InvalidNumber)
    }
}

impl std::str::FromStr for Decimal {
    type Err = Fault;
    fn from_str(text: &str) -> Result<Self> {
        let text = text
            .strip_prefix('-')
            .map_or((false, text), |text| (true, text));
        let (integer, fraction) = text.1.split_once('.').unwrap_or((text.1, ""));
        if integer.is_empty() || integer.len() > 20 || fraction.len() > 18 {
            return Err(Fault::InvalidNumber);
        }
        let mut value = 0i128;
        for byte in integer.bytes().chain(fraction.bytes()) {
            if !byte.is_ascii_digit() {
                return Err(Fault::InvalidNumber);
            }
            value = value * 10 + i128::from(byte - b'0');
        }
        Ok(Self::new(
            if text.0 { -value } else { value },
            fraction.len() as u8,
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Precision {
    pub price_scale: u8,
    pub quantity_scale: u8,
    pub tick: i64,
    pub step: i64,
}

impl Precision {
    pub fn new(price_scale: u8, quantity_scale: u8, tick: Decimal, step: Decimal) -> Result<Self> {
        let p = Self {
            price_scale,
            quantity_scale,
            tick: tick.at(price_scale)?,
            step: step.at(quantity_scale)?,
        };
        if p.tick <= 0 || p.step <= 0 {
            return Err(Fault::InvalidNumber);
        }
        Ok(p)
    }
    pub fn price(self, x: Decimal) -> Result<i64> {
        self.check_price(x.at(self.price_scale)?)
    }
    pub fn quantity(self, x: Decimal) -> Result<i64> {
        self.check_quantity(x.at(self.quantity_scale)?)
    }
    pub(crate) fn check_price(self, x: i64) -> Result<i64> {
        // Reference benchmark values and market prices share the same tick representation.
        if self.tick <= 0 || x % self.tick != 0 {
            Err(Fault::InvalidNumber)
        } else {
            Ok(x)
        }
    }
    pub(crate) fn check_quantity(self, x: i64) -> Result<i64> {
        if self.step <= 0 || x < 0 || x % self.step != 0 {
            Err(Fault::InvalidNumber)
        } else {
            Ok(x)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, serde::Deserialize)]
pub struct Source {
    pub provider: Uuid,
    pub dataset: Uuid,
    pub stream: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Binding {
    pub source: Source,
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub catalog_generation: Uuid,
    pub catalog_version: i64,
    pub precision: Precision,
    pub valid_from: Option<DateTime<Utc>>,
    pub valid_until: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Subscription {
    pub(crate) slot: u32,
    pub(crate) connection: Uuid,
    pub(crate) revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Times {
    pub exchange: Option<DateTime<Utc>>,
    pub provider: Option<DateTime<Utc>>,
    pub received_utc: DateTime<Utc>,
    pub received: Instant,
    pub normalized: Instant,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Level {
    pub price: i64,
    pub quantity: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Side {
    Bid,
    Ask,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Change {
    pub side: Side,
    /// Zero quantity deletes this aggregate level. Absence is distinct from zero.
    pub level: Level,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SessionStats {
    pub open: Option<i64>,
    pub high: Option<i64>,
    pub low: Option<i64>,
    pub previous_close: Option<i64>,
}

/// Extra cumulative and derived fields supplied by a quote-oriented feed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QuoteDetails {
    pub last_size: Option<i64>,
    #[serde(default, with = "optional_decimal")]
    pub average: Option<Decimal>,
    pub total_bid_size: Option<i64>,
    pub total_ask_size: Option<i64>,
    pub last_trade_time: Option<DateTime<Utc>>,
}

mod optional_decimal {
    use super::{Decimal, Deserialize, Serialize};
    use serde::{Deserializer, Serializer, de::Error as _};

    pub fn serialize<S: Serializer>(value: &Option<Decimal>, out: S) -> Result<S::Ok, S::Error> {
        value
            .map(|n| (n.coefficient.to_string(), n.scale))
            .serialize(out)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<Option<Decimal>, D::Error> {
        Option::<(String, u8)>::deserialize(input)?
            .map(|(coefficient, scale)| {
                let coefficient = coefficient.parse().map_err(D::Error::custom)?;
                Ok(Decimal::new(coefficient, scale))
            })
            .transpose()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct QuoteImage<'a> {
    pub last: i64,
    /// Indicative prices use the binding scale independently of the executable tick.
    pub indicative: bool,
    pub volume: Option<i64>,
    pub stats: Option<SessionStats>,
    pub details: Option<QuoteDetails>,
    pub depth: Option<(&'a [Level], &'a [Level])>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TradingStatus {
    PreOpen,
    Open,
    Halted,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ConnectionStatus {
    Connected,
    Recovering,
    Disconnected,
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedControl {
    Heartbeat,
    MarketStatus(TradingStatus),
    Disconnected,
    /// The old subscription and sequence epochs must be discarded.
    Reset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DepthKind {
    Top(u8),
    Full,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Observation<'a> {
    QuoteImage(QuoteImage<'a>),
    Trade {
        price: i64,
        size: i64,
    },
    LastPrice(i64),
    BestBidAsk {
        bid: Option<Level>,
        ask: Option<Level>,
    },
    QuoteSnapshot {
        last: Option<i64>,
        bid: Option<Level>,
        ask: Option<Level>,
        volume: Option<i64>,
    },
    DepthSnapshot {
        kind: DepthKind,
        bids: &'a [Level],
        asks: &'a [Level],
    },
    DepthUpdate(&'a [Change]),
    CumulativeVolume(i64),
    SessionStats(SessionStats),
    InstrumentStatus(TradingStatus),
    /// Trading date is sourced. Session number distinguishes sessions on a date.
    Session {
        number: u16,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event<'a> {
    pub subscription: Subscription,
    pub sequence: Option<u64>,
    pub trading_date: NaiveDate,
    pub times: Times,
    pub observation: Observation<'a>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum SequenceMode {
    Stream,
    Subscription,
    Unsequenced,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepthMode {
    None,
    Fixed(u8),
    Full { updates: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capabilities {
    pub sequences: SequenceMode,
    pub depth: DepthMode,
    pub trades: bool,
    pub snapshot_recovery: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Freshness {
    Empty,
    Current,
    Stale,
    RecoveryRequired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quote {
    pub source: Source,
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub catalog_version: i64,
    pub precision: Precision,
    pub trading_date: Option<NaiveDate>,
    pub session: Option<u16>,
    pub last_price: Option<i64>,
    pub last_price_fresh: bool,
    pub bid: Option<Level>,
    pub ask: Option<Level>,
    pub best_fresh: bool,
    pub volume: Option<i64>,
    pub statistics: SessionStats,
    pub status: Option<TradingStatus>,
    pub times: Option<Times>,
    pub applied: Option<Instant>,
    pub freshness: Freshness,
    pub book_synchronized: bool,
}

/// A provider-published candle image. Images replace an earlier image for the
/// same interval. The quantity is attributable to that interval alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BarImage {
    pub period: BarPeriod,
    pub start: DateTime<Utc>,
    pub trading_date: NaiveDate,
    pub prices: crate::analytics::Ohlc,
    pub volume: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BarPeriod {
    Minute,
    ThirtyMinutes,
    Day,
}

/// A callback borrows the observation for the duration of application.
/// Implementations should enqueue to a bounded sink and return false on loss.
pub trait Consumer {
    fn consume(&mut self, binding: Binding, event: &Event<'_>, applied: Instant) -> bool;

    fn bar_image(&mut self, _: Binding, _: BarImage, _: Times) -> bool {
        true
    }

    fn recover_bar_image(&mut self, _: Binding, _: BarImage, _: Times) {}

    fn advance_candles(&mut self, _: DateTime<Utc>, _: Instant) {}

    fn needs_bar_images(&self, _: Binding) -> bool {
        false
    }

    fn upstream_gap(&mut self) {}
}

pub struct NoConsumer;
impl Consumer for NoConsumer {
    fn consume(&mut self, _: Binding, _: &Event<'_>, _: Instant) -> bool {
        true
    }
}
