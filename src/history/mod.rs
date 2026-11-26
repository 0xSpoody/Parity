//! Isolated synthetic history slice. Journal I/O and database calls stay off the market writer.
mod journal;
mod store;
pub mod synthetic;

use anyhow::{Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::analytics::{HistoricalRevision, Method, Phase, SeriesKey, Timeframe};

pub use journal::{
    Capture, DrainOptions, DrainReport, Journal, SegmentOptions, Spool, capture, stream_capture,
};
pub use store::{BatchProfile, History, Progress, StoredEdition};

pub const MAX_BATCH: usize = 128;
pub const MAX_CONTINUOUS_BATCH: usize = 512;
const MAX_EDITIONS: usize = 8;
pub const FRAME: Timeframe = Timeframe::Seconds(1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Epoch {
    pub stream: Uuid,
    pub epoch: Uuid,
    pub predecessor: Option<Uuid>,
    pub series: SeriesKey,
    pub catalog_generation: Uuid,
    pub catalog_version: i64,
    pub from: DateTime<Utc>,
    pub until: DateTime<Utc>,
}

impl Epoch {
    fn validate(&self) -> Result<()> {
        ensure!(
            !self.stream.is_nil()
                && !self.epoch.is_nil()
                && !self.catalog_generation.is_nil()
                && self.catalog_version > 0
                && self.predecessor != Some(self.epoch)
                && self.series.source == crate::market_data::synthetic::SOURCE
                && self.series.listing.is_some()
                && self.series.method == Method::Trades
                && self.series.price_scale <= 18
                && self.series.quantity_scale <= 18
                && self.from < self.until
                && self.from.timestamp_subsec_nanos() == 0
                && self.until.timestamp_subsec_nanos() == 0,
            "invalid synthetic history epoch"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ObservationId {
    SourceSequence { scope: Uuid, sequence: u64 },
    Capture { epoch: Uuid, ordinal: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Trade {
    pub id: ObservationId,
    pub exchange: DateTime<Utc>,
    pub provider: Option<DateTime<Utc>>,
    pub received: DateTime<Utc>,
    pub trading_date: NaiveDate,
    pub price: i64,
    pub quantity: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GapReason {
    QueueOverflow,
    SpoolFull,
    ProducerStopped,
    SourceDiscontinuity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    pub trade: Option<Trade>,
    pub editions: Vec<HistoricalRevision>,
    pub close: Option<Close>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Close {
    pub gap: Option<GapReason>,
}

impl Frame {
    pub fn data(trade: Option<Trade>, editions: Vec<HistoricalRevision>) -> Self {
        Self {
            trade,
            editions,
            close: None,
        }
    }

    pub fn close(gap: Option<GapReason>) -> Self {
        Self {
            trade: None,
            editions: Vec::new(),
            close: Some(Close { gap }),
        }
    }

    fn validate(&self, epoch: &Epoch) -> Result<()> {
        if self.close.is_some() {
            ensure!(
                self.trade.is_none() && self.editions.is_empty(),
                "close must stand alone"
            );
            return Ok(());
        }
        ensure!(
            (self.trade.is_some() || !self.editions.is_empty())
                && self.editions.len() <= MAX_EDITIONS,
            "empty or oversized history frame"
        );
        if let Some(trade) = self.trade {
            let valid_id = match trade.id {
                ObservationId::SourceSequence { scope, sequence } => {
                    !scope.is_nil() && sequence > 0
                }
                ObservationId::Capture {
                    epoch: origin,
                    ordinal,
                } => origin == epoch.epoch && ordinal > 0,
            };
            ensure!(
                valid_id
                    && trade.quantity > 0
                    && (epoch.from..epoch.until).contains(&trade.exchange),
                "trade outside the immutable epoch contract"
            );
        }
        for edition in &self.editions {
            ensure!(
                edition.key.series == epoch.series
                    && edition.key.frame == FRAME
                    && (epoch.from..epoch.until).contains(&edition.key.start)
                    && edition.key.start.timestamp_subsec_nanos() == 0
                    && edition.revision > 0,
                "candle outside the immutable epoch contract"
            );
            if let Some(candle) = edition.value {
                ensure!(
                    candle.interval.start == edition.key.start
                        && candle.interval.end > candle.interval.start
                        && candle.interval.end <= epoch.until
                        && candle.revision == edition.revision
                        && candle.phase != Phase::Active,
                    "invalid completed candle edition"
                );
            }
        }
        Ok(())
    }
}
