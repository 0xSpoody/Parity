//! Isolated synthetic history slice. Journal I/O and database calls stay off the market writer.
pub mod eod;
pub mod fund_nav;
mod journal;
mod lifecycle;
mod rebuild;
mod records;
mod service;
mod store;
pub mod synthetic;

use anyhow::{Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::analytics::{Gap, HistoricalRevision, Method, Phase, SeriesKey, Timeframe};

pub use journal::{
    Capture, DrainOptions, DrainReport, Journal, SegmentOptions, Spool, capture, stream_capture,
};
pub use lifecycle::{AgedTable, Maintenance, Retention, RetentionHold, RetentionResult};
pub use rebuild::Rebuild;
pub use records::{
    Evidence, HistoryEvent, ObservationKind, ObservationRecord, Payload, Quality, StoredObservation,
};
pub use service::{
    Access, Contract, GrantUse, HistoricalReader, HistoryError, HistoryService, Item, Page,
    ReadRequest, Shape, Status,
};
pub use store::{BatchProfile, History, Progress, StoredEdition};

pub const MAX_BATCH: usize = 128;
pub const MAX_CONTINUOUS_BATCH: usize = 512;
const MAX_EDITIONS: usize = 8;
pub const FRAME: Timeframe = Timeframe::Seconds(1);

fn frame_code(frame: Timeframe) -> i16 {
    match frame {
        Timeframe::Seconds(seconds) => i16::try_from(seconds).expect("validated history timeframe"),
        Timeframe::Daily => -1,
        Timeframe::Weekly => -2,
        Timeframe::Monthly => -3,
        Timeframe::Yearly => -4,
    }
}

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backfill: Option<Backfill>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backfill {
    pub gap_epoch: Option<Uuid>,
    pub evidence: Uuid,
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
                && !self.series.instrument.is_nil()
                && !self.series.specification.is_nil()
                && (!matches!(self.series.method, Method::Trades) || self.series.listing.is_some())
                && self.series.price_scale <= 18
                && self.series.quantity_scale <= 18
                && self.from < self.until
                && self.from.timestamp_subsec_nanos() == 0
                && self.until.timestamp_subsec_nanos() == 0,
            "invalid synthetic history epoch"
        );
        if let Some(backfill) = self.backfill {
            ensure!(
                self.predecessor.is_some()
                    && !backfill.evidence.is_nil()
                    && backfill.gap_epoch.is_none_or(|gap| !gap.is_nil()),
                "invalid backfill evidence"
            );
        }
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
    IncompleteSource,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    // A verified journal can supply the original receipt digest for a legacy quote.
    #[serde(skip)]
    legacy_receipt: Option<Box<([u8; 32], [u8; 32])>>,
    pub trade: Option<Trade>,
    pub editions: Vec<HistoricalRevision>,
    pub close: Option<Close>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<Box<ObservationRecord>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supersedes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair: Option<GapRepair>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<GapRepair>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality_gap: Option<Gap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebuild_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GapRepair {
    pub scope: Uuid,
    pub first: u64,
    pub last: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Close {
    pub gap: Option<GapReason>,
}

impl Frame {
    pub fn data(trade: Option<Trade>, editions: Vec<HistoricalRevision>) -> Self {
        Self {
            legacy_receipt: None,
            trade,
            editions,
            close: None,
            observation: None,
            supersedes: None,
            repair: None,
            missing: None,
            quality_gap: None,
            rebuild_at: None,
        }
    }

    pub fn close(gap: Option<GapReason>) -> Self {
        Self {
            legacy_receipt: None,
            trade: None,
            editions: Vec::new(),
            close: Some(Close { gap }),
            observation: None,
            supersedes: None,
            repair: None,
            missing: None,
            quality_gap: None,
            rebuild_at: None,
        }
    }

    pub fn observed(observation: ObservationRecord, editions: Vec<HistoricalRevision>) -> Self {
        Self {
            legacy_receipt: None,
            trade: None,
            editions,
            close: None,
            observation: Some(Box::new(observation)),
            supersedes: None,
            repair: None,
            missing: None,
            quality_gap: None,
            rebuild_at: None,
        }
    }

    fn has_observation(&self) -> bool {
        self.trade.is_some() || self.observation.is_some()
    }

    fn has_data(&self) -> bool {
        self.has_observation() || !self.editions.is_empty() || self.quality_gap.is_some()
    }

    fn is_trade(&self) -> bool {
        self.trade.is_some()
            || self
                .observation
                .as_ref()
                .is_some_and(|o| matches!(o.payload, Payload::Trade { .. }))
    }

    fn validate(&self, epoch: &Epoch) -> Result<()> {
        ensure!(
            self.rebuild_at.is_none_or(|at| at >= 0
                && epoch.backfill.is_some()
                && !self.has_observation()
                && !self.editions.is_empty()),
            "invalid rebuild frontier"
        );
        if self.close.is_some() {
            ensure!(
                !self.has_data() && self.supersedes.is_none(),
                "close must stand alone"
            );
            if let Some(repair) = self.repair {
                ensure!(
                    self.close.is_some_and(|close| close.gap.is_none())
                        && epoch.backfill.and_then(|mode| mode.gap_epoch).is_some()
                        && !repair.scope.is_nil()
                        && repair.first > 0
                        && repair
                            .last
                            .checked_sub(repair.first)
                            .is_some_and(|span| span < 10_000),
                    "invalid historical gap repair"
                );
            }
            if let Some(missing) = self.missing {
                ensure!(
                    self.close
                        .is_some_and(|close| close.gap == Some(GapReason::SourceDiscontinuity))
                        && epoch.backfill.is_none()
                        && !missing.scope.is_nil()
                        && missing.first > 0
                        && missing
                            .last
                            .checked_sub(missing.first)
                            .is_some_and(|span| span < 10_000),
                    "invalid evidenced sequence gap"
                );
            }
            return Ok(());
        }
        ensure!(
            !(self.trade.is_some() && self.observation.is_some())
                && self.missing.is_none()
                && self.repair.is_none()
                && self.supersedes.is_none_or(|fence| fence > 0
                    && epoch.backfill.is_some()
                    && self.editions.len() == 1)
                && self.has_data()
                && self.editions.len() <= MAX_EDITIONS,
            "empty or oversized history frame"
        );
        if let Some(gap) = self.quality_gap {
            ensure!(
                gap.from >= epoch.from && gap.from < gap.until && gap.until <= epoch.until,
                "quality gap outside the immutable epoch contract"
            );
        }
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
                epoch.series.method == Method::Trades
                    && valid_id
                    && trade.quantity > 0
                    && (epoch.from..epoch.until).contains(&trade.exchange),
                "trade outside the immutable epoch contract"
            );
        }
        if let Some(record) = &self.observation {
            record.validate(epoch)?;
        }
        for edition in &self.editions {
            ensure!(
                edition.key.series == epoch.series
                    && Timeframe::STANDARD.contains(&edition.key.frame)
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
