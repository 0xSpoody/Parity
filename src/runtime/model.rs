use std::{sync::Arc, time::Instant};

use chrono::{DateTime, NaiveDate, Utc};
use sqlx::{FromRow, types::BigDecimal};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Scope {
    Global,
    Venue(Uuid),
    Segment(Uuid),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct MarketFilter {
    pub venue: Option<Uuid>,
    pub segment: Option<Uuid>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resolution<T> {
    Found(T),
    NotFound,
    Ambiguous,
    Expired,
    Unsupported,
    Unresolved,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    Equity,
    FixedIncome,
    FundUnit,
    TrustUnit,
    Benchmark,
    Future,
    Option,
    Commodity,
    CurrencyPair,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AssetClass {
    Equity,
    FixedIncome,
    Fund,
    Trust,
    Benchmark,
    Commodity,
    Currency,
    Derivative,
}

impl Kind {
    pub(super) fn parse(value: &str) -> anyhow::Result<Self> {
        Ok(match value {
            "equity" => Self::Equity,
            "fixed_income" => Self::FixedIncome,
            "fund_unit" => Self::FundUnit,
            "trust_unit" => Self::TrustUnit,
            "benchmark" => Self::Benchmark,
            "future" => Self::Future,
            "option" => Self::Option,
            "commodity" => Self::Commodity,
            "currency_pair" => Self::CurrencyPair,
            _ => anyhow::bail!("unsupported canonical instrument kind"),
        })
    }
    pub(super) fn asset_class(self) -> Option<AssetClass> {
        Some(match self {
            Self::Equity => AssetClass::Equity,
            Self::FixedIncome => AssetClass::FixedIncome,
            Self::FundUnit => AssetClass::Fund,
            Self::TrustUnit => AssetClass::Trust,
            Self::Benchmark => AssetClass::Benchmark,
            Self::Commodity => AssetClass::Commodity,
            Self::CurrencyPair => AssetClass::Currency,
            Self::Future | Self::Option => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListingStatus {
    Unknown,
    Planned,
    Active,
    Suspended,
    Expired,
    Delisted,
    Retired,
}

impl ListingStatus {
    pub(super) fn parse(value: Option<&str>) -> anyhow::Result<Self> {
        Ok(match value {
            None => Self::Unknown,
            Some("planned") => Self::Planned,
            Some("active") => Self::Active,
            Some("suspended") => Self::Suspended,
            Some("expired") => Self::Expired,
            Some("delisted") => Self::Delisted,
            Some("retired") => Self::Retired,
            _ => anyhow::bail!("unsupported listing status"),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum OptionRight {
    Call,
    Put,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RuntimeInstrumentId {
    pub(super) generation: Uuid,
    pub(super) slot: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RuntimeListingId {
    pub(super) generation: Uuid,
    pub(super) slot: u32,
}

#[derive(Debug)]
pub struct Instrument {
    pub id: Uuid,
    pub kind: Kind,
    pub asset_class: AssetClass,
    pub name: Arc<str>,
    pub issuer: Option<Arc<str>>,
    pub scheme: Option<Arc<str>>,
    pub product: Option<Arc<str>>,
    pub category: Option<Arc<str>>,
    pub(super) derivative: Option<u32>,
}

#[derive(Debug)]
pub struct Listing {
    pub id: Uuid,
    pub venue_id: Uuid,
    pub segment_id: Uuid,
    pub status: ListingStatus,
    pub(super) instrument: u32,
    pub(super) terms: Option<u32>,
}

#[derive(Debug, FromRow)]
pub struct ListingTerms {
    pub quote_currency_id: Uuid,
    pub price_tick: BigDecimal,
    pub quantity_step: BigDecimal,
    pub price_scale: i16,
    pub quantity_scale: i16,
    pub settlement_convention_id: Option<Uuid>,
}

#[derive(Debug, FromRow)]
pub struct Specification {
    pub expiry: NaiveDate,
    pub last_trade_at: Option<DateTime<Utc>>,
    pub strike: Option<BigDecimal>,
    pub exercise_style: Option<String>,
    pub lot_size: BigDecimal,
    pub multiplier: BigDecimal,
    pub quantity_freeze: Option<BigDecimal>,
    pub settlement_method: String,
    pub settlement_currency_id: Option<Uuid>,
}

#[derive(Debug, FromRow)]
pub struct Denomination {
    pub currency_id: Uuid,
    pub quotation_kind: String,
    pub trading_unit: String,
    pub trading_quantity: BigDecimal,
    pub quotation_unit: String,
    pub quotation_quantity: BigDecimal,
    pub delivery_unit: Option<String>,
    pub delivery_quantity: Option<BigDecimal>,
    pub delivery_grade: Option<String>,
    pub delivery_location: Option<String>,
    pub quality_ref: Option<String>,
    pub delivery_from: Option<NaiveDate>,
    pub delivery_through: Option<NaiveDate>,
    pub tender_from: Option<NaiveDate>,
    pub tender_through: Option<NaiveDate>,
    pub settlement_ref: Option<String>,
    pub exercise_outcome: Option<String>,
}

#[derive(Debug)]
pub struct Derivative {
    pub right: Option<OptionRight>,
    pub expired: bool,
    pub specification_complete: bool,
    pub specification: Option<Specification>,
    pub denomination: Option<Box<Denomination>>,
    pub(super) instrument: u32,
    pub(super) listing: u32,
    pub(super) underlying: u32,
}

#[derive(Clone, Copy, Default)]
pub struct ChainFilter<'a> {
    pub market: MarketFilter,
    pub expiry: Option<NaiveDate>,
    pub right: Option<OptionRight>,
    pub kind: Option<Kind>,
    pub strike: Option<&'a BigDecimal>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProviderPurpose {
    MarketData,
    Execution,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ProviderRoute {
    pub provider: Uuid,
    pub namespace: Uuid,
    pub capability: Uuid,
    pub purpose: ProviderPurpose,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EffectiveRange {
    pub from: Option<DateTime<Utc>>,
    pub until: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy, Debug)]
pub struct Target<'a> {
    pub instrument: &'a Instrument,
    pub listing: Option<&'a Listing>,
}

#[derive(Clone, Copy, Debug)]
pub struct ProviderMatch<'a> {
    pub target: Target<'a>,
    pub value: &'a str,
    pub series: Option<&'a str>,
    pub scope: Scope,
    pub effective: EffectiveRange,
}

#[derive(Clone, Copy, Debug)]
pub struct Readiness {
    pub identity_present: bool,
    pub specification_complete: bool,
    pub listing_status: ListingStatus,
    pub expired: bool,
    /// Entitlements and operation eligibility are checked outside the catalog.
    pub authorization: Authorization,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Authorization {
    Unchecked,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub instruments: u32,
    pub listings: u32,
    pub identifiers: u32,
    pub search_entries: usize,
    pub string_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            instruments: 300_000,
            listings: 450_000,
            identifiers: 1_500_000,
            search_entries: 5_000_000,
            string_bytes: 192 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SnapshotVersion {
    pub publication: i64,
    pub effective_at: DateTime<Utc>,
    pub next_transition: Option<DateTime<Utc>>,
    pub(super) observed: Instant,
}

impl SnapshotVersion {
    /// Conservative monotonic deadline for the effective projection.
    pub fn usable_until(self, max_age: std::time::Duration) -> Option<Instant> {
        let limit = self
            .next_transition
            .and_then(|boundary| (boundary - self.effective_at).to_std().ok())
            .map_or(max_age, |boundary| boundary.min(max_age));
        self.observed.checked_add(limit)
    }
}

#[derive(Debug, Default, serde::Serialize)]
pub struct Footprint {
    pub instrument_record_bytes: usize,
    pub listing_record_bytes: usize,
    pub instrument_and_listing_bytes: usize,
    pub identifier_bytes: usize,
    pub string_bytes: usize,
    pub lookup_index_bytes: usize,
    pub search_index_bytes: usize,
    pub derivative_chain_bytes: usize,
    pub derivative_record_bytes: usize,
    pub other_reference_bytes: usize,
}

impl Footprint {
    pub fn estimated_bytes(&self) -> usize {
        self.instrument_and_listing_bytes
            + self.identifier_bytes
            + self.string_bytes
            + self.lookup_index_bytes
            + self.search_index_bytes
            + self.derivative_chain_bytes
            + self.derivative_record_bytes
            + self.other_reference_bytes
    }
}
