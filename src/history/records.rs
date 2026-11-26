use anyhow::{Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    analytics::{Clock, Method, TimeQuality},
    market_data::{
        Binding, Change, ConnectionStatus, Decimal, DepthKind, Event, Level, MAX_CHANGES,
        MAX_DEPTH, Observation, Precision, QuoteDetails, SessionStats, Times, TradingStatus,
    },
};

use super::{Epoch, ObservationId, Trade};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Evidence {
    pub currency: Option<Uuid>,
    pub multiplier: Option<Decimal>,
    pub permission: Uuid,
    pub quality: Quality,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Quality {
    Observed,
    Indicative,
    Incomplete,
    Recovered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationKind {
    Trade,
    TradeAmendment,
    QuoteImage,
    QuoteSnapshot,
    BestBidAsk,
    DepthSnapshot,
    DepthUpdate,
    LastPrice,
    Index,
    Reference,
    CumulativeVolume,
    OpenInterest,
    SessionStats,
    InstrumentStatus,
    MarketStatus,
    ConnectionStatus,
    Session,
    QualityTransition,
}

impl ObservationKind {
    pub(super) fn code(self) -> &'static str {
        match self {
            Self::Trade => "trade",
            Self::TradeAmendment => "trade_amendment",
            Self::QuoteImage => "quote_image",
            Self::QuoteSnapshot => "quote_snapshot",
            Self::BestBidAsk => "best_bid_ask",
            Self::DepthSnapshot => "depth_snapshot",
            Self::DepthUpdate => "depth_update",
            Self::LastPrice => "last_price",
            Self::Index => "index",
            Self::Reference => "reference",
            Self::CumulativeVolume => "cumulative_volume",
            Self::OpenInterest => "open_interest",
            Self::SessionStats => "session_stats",
            Self::InstrumentStatus => "instrument_status",
            Self::MarketStatus => "market_status",
            Self::ConnectionStatus => "connection_status",
            Self::Session => "session",
            Self::QualityTransition => "quality_transition",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookImage {
    pub bids: Box<[Level]>,
    pub asks: Box<[Level]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Payload {
    Trade {
        price: i64,
        quantity: i64,
    },
    TradeAmendment {
        original: ObservationId,
        prior: Option<ObservationId>,
        replacement: Option<Level>,
        evidence: Uuid,
    },
    QuoteImage {
        last: i64,
        indicative: bool,
        volume: Option<i64>,
        interest: Option<i64>,
        stats: Option<SessionStats>,
        details: Option<QuoteDetails>,
        depth: Option<BookImage>,
    },
    QuoteSnapshot {
        last: Option<i64>,
        bid: Option<Level>,
        ask: Option<Level>,
        volume: Option<i64>,
        interest: Option<i64>,
    },
    BestBidAsk {
        bid: Option<Level>,
        ask: Option<Level>,
    },
    DepthSnapshot {
        depth_kind: DepthKind,
        book: BookImage,
    },
    DepthUpdate {
        changes: Box<[Change]>,
    },
    LastPrice {
        price: i64,
    },
    Index {
        value: i64,
    },
    Reference {
        value: i64,
    },
    CumulativeVolume {
        value: i64,
    },
    OpenInterest {
        value: i64,
    },
    SessionStats {
        stats: SessionStats,
    },
    InstrumentStatus {
        status: TradingStatus,
    },
    MarketStatus {
        status: TradingStatus,
    },
    ConnectionStatus {
        status: ConnectionStatus,
    },
    Session {
        number: u16,
    },
    QualityTransition {
        prior: Quality,
        current: Quality,
        evidence: Uuid,
    },
}

impl Payload {
    fn normalized(observation: Observation<'_>, method: Method) -> Result<Self> {
        let image = |bids: &[Level], asks: &[Level]| -> Result<BookImage> {
            ensure!(
                bids.len() <= MAX_DEPTH && asks.len() <= MAX_DEPTH,
                "history book limit"
            );
            Ok(BookImage {
                bids: bids.into(),
                asks: asks.into(),
            })
        };
        Ok(match observation {
            Observation::Trade { price, size } => Self::Trade {
                price,
                quantity: size,
            },
            Observation::QuoteImage(q) => Self::QuoteImage {
                last: q.last,
                indicative: q.indicative,
                volume: q.volume,
                interest: q.interest,
                stats: q.stats,
                details: q.details,
                depth: q.depth.map(|(bids, asks)| image(bids, asks)).transpose()?,
            },
            Observation::QuoteSnapshot {
                last,
                bid,
                ask,
                volume,
                interest,
            } => Self::QuoteSnapshot {
                last,
                bid,
                ask,
                volume,
                interest,
            },
            Observation::BestBidAsk { bid, ask } => Self::BestBidAsk { bid, ask },
            Observation::DepthSnapshot { kind, bids, asks } => Self::DepthSnapshot {
                depth_kind: kind,
                book: image(bids, asks)?,
            },
            Observation::DepthUpdate(changes) => {
                ensure!(changes.len() <= MAX_CHANGES, "history depth change limit");
                Self::DepthUpdate {
                    changes: changes.into(),
                }
            }
            Observation::LastPrice(value) => match method {
                Method::Index => Self::Index { value },
                Method::Reference => Self::Reference { value },
                _ => Self::LastPrice { price: value },
            },
            Observation::CumulativeVolume(value) => Self::CumulativeVolume { value },
            Observation::OpenInterest(value) => Self::OpenInterest { value },
            Observation::SessionStats(stats) => Self::SessionStats { stats },
            Observation::InstrumentStatus(status) => Self::InstrumentStatus { status },
            Observation::Session { number } => Self::Session { number },
        })
    }

    pub(super) fn bounded(&self) -> bool {
        let bounded_book =
            |book: &BookImage| book.bids.len() <= MAX_DEPTH && book.asks.len() <= MAX_DEPTH;
        match self {
            Self::DepthSnapshot { book, .. }
            | Self::QuoteImage {
                depth: Some(book), ..
            } => bounded_book(book),
            Self::DepthUpdate { changes } => changes.len() <= MAX_CHANGES,
            _ => true,
        }
    }
}

/// Control records are scoped by the host to an existing canonical series.
/// A missing upstream sequence remains missing in the record.
pub struct HistoryEvent {
    pub connection: Uuid,
    pub sequence: Option<u64>,
    pub trading_date: NaiveDate,
    pub times: Times,
    pub payload: Payload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationRecord {
    version: u8,
    pub id: ObservationId,
    pub connection: Uuid,
    pub sequence: Option<u64>,
    pub effective: DateTime<Utc>,
    pub clock: TimeQuality,
    pub exchange: Option<DateTime<Utc>>,
    pub provider: Option<DateTime<Utc>>,
    pub received: DateTime<Utc>,
    pub trading_date: NaiveDate,
    pub catalog_generation: Uuid,
    pub catalog_version: i64,
    pub precision: Precision,
    pub evidence: Evidence,
    pub payload: Payload,
}

impl ObservationRecord {
    /// Call with a normalized event accepted by the market engine.
    pub fn accepted(
        epoch: &Epoch,
        binding: Binding,
        event: &Event<'_>,
        id: ObservationId,
        clock: Clock,
        evidence: Evidence,
    ) -> Result<Self> {
        let record = HistoryEvent {
            connection: event.subscription.connection,
            sequence: event.sequence,
            trading_date: event.trading_date,
            times: event.times,
            payload: Payload::normalized(event.observation, epoch.series.method)?,
        };
        Self::from_event(epoch, binding, record, id, clock, evidence)
    }

    pub fn control(
        epoch: &Epoch,
        binding: Binding,
        event: HistoryEvent,
        id: ObservationId,
        clock: Clock,
        evidence: Evidence,
    ) -> Result<Self> {
        ensure!(
            matches!(
                event.payload,
                Payload::MarketStatus { .. }
                    | Payload::ConnectionStatus { .. }
                    | Payload::QualityTransition { .. }
                    | Payload::TradeAmendment { .. }
            ),
            "not a historical control observation"
        );
        Self::from_event(epoch, binding, event, id, clock, evidence)
    }

    fn from_event(
        epoch: &Epoch,
        binding: Binding,
        event: HistoryEvent,
        id: ObservationId,
        clock: Clock,
        evidence: Evidence,
    ) -> Result<Self> {
        ensure!(
            binding.instrument == epoch.series.instrument
                && binding.listing == epoch.series.listing
                && binding.source == epoch.series.source,
            "history binding differs from the series"
        );
        let (effective, clock) = clock.resolve(event.times)?;
        ensure!(
            binding.valid_from.is_none_or(|start| effective >= start)
                && binding.valid_until.is_none_or(|end| effective < end),
            "history binding is outside validity"
        );
        let record = Self {
            version: 1,
            id,
            connection: event.connection,
            sequence: event.sequence,
            effective,
            clock,
            exchange: event.times.exchange,
            provider: event.times.provider,
            received: event.times.received_utc,
            trading_date: event.trading_date,
            catalog_generation: binding.catalog_generation,
            catalog_version: binding.catalog_version,
            precision: binding.precision,
            evidence,
            payload: event.payload,
        };
        record.validate(epoch)?;
        Ok(record)
    }

    pub(super) fn validate(&self, epoch: &Epoch) -> Result<()> {
        let valid_identity = match self.id {
            ObservationId::SourceSequence { scope, sequence } => {
                !scope.is_nil() && sequence > 0 && self.sequence == Some(sequence)
            }
            ObservationId::Capture {
                epoch: origin,
                ordinal,
            } => origin == epoch.epoch && ordinal > 0,
        };
        let clock_matches = match self.clock {
            TimeQuality::Exchange => self.exchange == Some(self.effective),
            TimeQuality::Provider => {
                self.exchange.is_none() && self.provider == Some(self.effective)
            }
            TimeQuality::Reception => {
                self.exchange.is_none()
                    && self.provider.is_none()
                    && self.received == self.effective
            }
        };
        let p = self.precision;
        let payload_matches = match &self.payload {
            Payload::Trade { price, quantity } => {
                p.check_price(*price).is_ok()
                    && *quantity > 0
                    && p.check_quantity(*quantity).is_ok()
            }
            Payload::TradeAmendment {
                original,
                prior,
                replacement,
                evidence,
            } => {
                epoch
                    .backfill
                    .is_some_and(|mode| mode.evidence == *evidence)
                    && *original != self.id
                    && *prior != Some(self.id)
                    && *prior != Some(*original)
                    && replacement.is_none_or(|level| {
                        level.quantity > 0
                            && p.check_price(level.price).is_ok()
                            && p.check_quantity(level.quantity).is_ok()
                    })
            }
            Payload::Index { .. } => epoch.series.method == Method::Index,
            Payload::Reference { .. } => epoch.series.method == Method::Reference,
            Payload::QualityTransition {
                prior,
                current,
                evidence,
            } => prior != current && !evidence.is_nil() && *current == self.evidence.quality,
            _ => true,
        };
        ensure!(
            self.version == 1
                && valid_identity
                && clock_matches
                && !self.connection.is_nil()
                && (epoch.from..epoch.until).contains(&self.effective)
                && self.catalog_generation == epoch.catalog_generation
                && self.catalog_version == epoch.catalog_version
                && p.tick > 0
                && p.step > 0
                && p.price_scale == epoch.series.price_scale
                && p.quantity_scale == epoch.series.quantity_scale
                && self
                    .evidence
                    .currency
                    .is_none_or(|currency| !currency.is_nil())
                && self
                    .evidence
                    .multiplier
                    .is_none_or(|m| m.scale <= 18 && m.coefficient > 0)
                && !self.evidence.permission.is_nil()
                && self.payload.bounded()
                && payload_matches,
            "observation outside the immutable epoch contract"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoredObservation {
    Trade(Trade),
    Normalized(Box<ObservationRecord>),
}
