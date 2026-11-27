use std::{fmt, time::Duration};

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    market_data::{Decimal, Precision},
    runtime::{AssetClass, CatalogStore, Kind, ProviderPurpose, ProviderRoute, Resolution, Scope},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Account {
    pub tenant: Uuid,
    pub id: Uuid,
}

/// Supplied by the trusted synthetic harness after authenticating the caller.
/// There is no public transport for these identities.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Principal(pub Uuid);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    DayLimit,
    Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RequestTerms {
    pub quantity: Decimal,
    pub limit: Decimal,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    #[default]
    Limit,
    Market,
    StopLimit,
    StopMarket,
}

impl OrderType {
    pub fn is_stop(self) -> bool {
        matches!(self, Self::StopLimit | Self::StopMarket)
    }

    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Limit => "limit",
            Self::Market => "market",
            Self::StopLimit => "stop_limit",
            Self::StopMarket => "stop_market",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Product {
    #[default]
    Legacy,
    Delivery,
    Intraday,
    Financing,
    Carry,
}

impl Product {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::Delivery => "delivery",
            Self::Intraday => "intraday",
            Self::Financing => "financing",
            Self::Carry => "carry",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Validity {
    #[default]
    Day,
    Ioc,
    Gtc,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Instruction {
    pub order_type: OrderType,
    pub product: Product,
    pub validity: Validity,
}

impl Instruction {
    fn is_legacy(&self) -> bool {
        *self == Self::default()
    }

    pub(crate) fn prices(
        self,
        side: Side,
        expected: Terms,
        proposed: Terms,
        status: Status,
    ) -> bool {
        expected.instruction == proposed.instruction
            && expected.reduce_from == proposed.reduce_from
            && self.validity == Validity::Day
            && self.order_type != OrderType::Market
            && (!self.order_type.is_stop()
                || !status.activated()
                || self.order_type == OrderType::StopLimit && expected.trigger == proposed.trigger)
            && (status.activated()
                || match (proposed.trigger, proposed.limit, side) {
                    (Some(trigger), Some(limit), Side::Buy) => limit >= trigger,
                    (Some(trigger), Some(limit), Side::Sell) => limit <= trigger,
                    _ => true,
                })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OrderRequest {
    pub quantity: Decimal,
    pub limit: Option<Decimal>,
    pub trigger: Option<Decimal>,
}

impl OrderRequest {
    pub(crate) fn supported_scale(self) -> bool {
        [Some(self.quantity), self.limit, self.trigger]
            .into_iter()
            .flatten()
            .all(|v| v.scale <= 18)
    }

    fn normalize(&mut self) {
        self.quantity = normalize(self.quantity);
        self.limit = self.limit.map(normalize);
        self.trigger = self.trigger.map(normalize);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionAsset {
    Equity,
    Etf,
    Future,
    Option,
    CommodityFuture,
    CommodityOption,
    CurrencyFuture,
    CurrencyOption,
}

impl ExecutionAsset {
    fn from_catalog(kind: Kind, underlying: Option<AssetClass>) -> Option<Self> {
        Some(match (kind, underlying) {
            (Kind::Equity, _) => Self::Equity,
            (Kind::FundUnit, _) => Self::Etf,
            (Kind::Future, Some(AssetClass::Commodity)) => Self::CommodityFuture,
            (Kind::Future, Some(AssetClass::Currency)) => Self::CurrencyFuture,
            (Kind::Option, Some(AssetClass::Commodity)) => Self::CommodityOption,
            (Kind::Option, Some(AssetClass::Currency)) => Self::CurrencyOption,
            (Kind::Future, _) => Self::Future,
            (Kind::Option, _) => Self::Option,
            _ => return None,
        })
    }

    pub(crate) fn cash(self) -> bool {
        matches!(self, Self::Equity | Self::Etf)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Place {
        instrument: Uuid,
        listing: Uuid,
        side: Side,
        capability: Capability,
        terms: RequestTerms,
    },
    Amend {
        order: Uuid,
        expected: i64,
        terms: RequestTerms,
    },
    PlaceOrder {
        instrument: Uuid,
        listing: Uuid,
        side: Side,
        instruction: Instruction,
        terms: OrderRequest,
    },
    AmendOrder {
        order: Uuid,
        expected: i64,
        terms: OrderRequest,
    },
    ExitPosition {
        instrument: Uuid,
        listing: Uuid,
        side: Side,
        product: Product,
        quantity: Decimal,
        expected_position: Decimal,
    },
    Cancel {
        order: Uuid,
        expected: i64,
    },
}

impl Action {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Place { .. } | Self::PlaceOrder { .. } | Self::ExitPosition { .. } => "place",
            Self::Amend { .. } | Self::AmendOrder { .. } => "amend",
            Self::Cancel { .. } => "cancel",
        }
    }

    pub(crate) fn target(&self) -> Option<(Uuid, i64)> {
        match self {
            Self::Place { .. } | Self::PlaceOrder { .. } | Self::ExitPosition { .. } => None,
            Self::Amend {
                order, expected, ..
            }
            | Self::AmendOrder {
                order, expected, ..
            }
            | Self::Cancel { order, expected } => Some((*order, *expected)),
        }
    }

    pub(crate) fn terms(&self) -> Option<OrderRequest> {
        match self {
            Self::Place { terms, .. } | Self::Amend { terms, .. } => Some(OrderRequest {
                quantity: terms.quantity,
                limit: Some(terms.limit),
                trigger: None,
            }),
            Self::PlaceOrder { terms, .. } | Self::AmendOrder { terms, .. } => Some(*terms),
            Self::ExitPosition { quantity, .. } => Some(OrderRequest {
                quantity: *quantity,
                limit: None,
                trigger: None,
            }),
            Self::Cancel { .. } => None,
        }
    }

    pub(crate) fn instruction(&self) -> Instruction {
        match self {
            Self::PlaceOrder { instruction, .. } => *instruction,
            Self::ExitPosition { product, .. } => Instruction {
                product: *product,
                order_type: OrderType::Market,
                validity: Validity::Ioc,
            },
            _ => Instruction::default(),
        }
    }

    pub(crate) fn canonical(mut self) -> Self {
        match &mut self {
            Self::Place { terms, .. } | Self::Amend { terms, .. } => {
                terms.quantity = normalize(terms.quantity);
                terms.limit = normalize(terms.limit);
            }
            Self::AmendOrder { terms, .. } | Self::PlaceOrder { terms, .. } => terms.normalize(),
            Self::ExitPosition {
                quantity,
                expected_position,
                ..
            } => {
                *quantity = normalize(*quantity);
                *expected_position = normalize(*expected_position);
            }
            Self::Cancel { .. } => {}
        }
        self
    }
}

fn normalize(mut number: Decimal) -> Decimal {
    while number.scale > 0 && number.coefficient % 10 == 0 {
        number.coefficient /= 10;
        number.scale -= 1;
    }
    number
}

#[derive(Clone, Debug)]
pub struct Command {
    pub key: Uuid,
    pub account: Account,
    pub action: Action,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Terms {
    /// Units of 10^-quantity_scale from the immutable route evidence.
    pub total: i64,
    /// Units of 10^-price_scale from the immutable route evidence.
    pub limit: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<i64>,
    #[serde(default, skip_serializing_if = "Instruction::is_legacy")]
    pub instruction: Instruction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reduce_from: Option<i64>,
}

impl Terms {
    pub(crate) fn price_allowed(self, side: Side, price: i64) -> bool {
        self.limit.is_none_or(|limit| match side {
            Side::Buy => price <= limit,
            Side::Sell => price >= limit,
        })
    }

    pub(crate) fn triggered(self, side: Side, price: i64) -> bool {
        self.trigger.is_some_and(|trigger| match side {
            Side::Buy => price >= trigger,
            Side::Sell => price <= trigger,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Unreported,
    Registered,
    AwaitingTrigger,
    Triggered,
    Working,
    Partial,
    Filled,
    Canceled,
    Expired,
    Rejected,
}

impl Status {
    pub(crate) fn activated(self) -> bool {
        matches!(
            self,
            Self::Triggered | Self::Working | Self::Partial | Self::Filled
        )
    }

    pub fn terminal(self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Canceled | Self::Expired | Self::Rejected
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Quality {
    Unverified,
    Verified,
    Incomplete,
    Unknown,
    Conflicted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Denial {
    Unauthorized,
    Disabled,
    Busy,
    Conflict,
    OrderUnavailable,
    StaleOrder,
    StaleCatalog,
    Mapping,
    Specification,
    OutsideSession,
    Unsupported,
    InvalidTerms,
    UnknownOutcome,
    RestoreFenced,
    BrokerUnavailable,
    BrokerStale,
    BrokerConflict,
}

impl fmt::Display for Denial {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for Denial {}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub command: Uuid,
    pub order: Uuid,
    pub accepted_at: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum CommandState {
    Accepted,
    Armed,
    Unknown,
    Escalated,
    Resolved,
    Denied,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommandStatus {
    pub receipt: Receipt,
    pub state: CommandState,
    pub disposition: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Projection {
    pub order: Uuid,
    /// Local event and outbox order, independent of broker sequence.
    pub version: i64,
    pub status: Status,
    pub quality: Quality,
    pub working: Terms,
    pub side: Side,
    pub filled: i64,
    pub reported_filled: i64,
    pub broker_sequence: i64,
    pub terms_revision: i64,
    pub broker_order: Option<Uuid>,
    pub venue_order: Option<Uuid>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct Binding {
    pub instrument: Uuid,
    pub listing: Uuid,
    pub provider: Uuid,
    pub currency: Uuid,
    pub segment: Uuid,
    pub venue: Uuid,
    pub alias: String,
    pub listing_terms: Uuid,
    pub mapping: Uuid,
    pub availability: Uuid,
    pub specification: Option<Uuid>,
    pub denomination: Option<Uuid>,
    pub session: Uuid,
    pub date: NaiveDate,
    pub session_end: DateTime<Utc>,
    pub catalog_version: i64,
    pub precision: Precision,
    pub lot: i64,
    pub maximum: i64,
    pub multiplier: Decimal,
    #[serde(default)]
    pub asset: Option<ExecutionAsset>,
    #[serde(default)]
    pub settlement_currency: Option<Uuid>,
    #[serde(default)]
    pub settlement_convention: Option<Uuid>,
}

impl Binding {
    pub(crate) fn matches_route(&self, mut refreshed: Self) -> bool {
        if self.asset.is_none() {
            refreshed.asset = None;
            refreshed.settlement_currency = None;
            refreshed.settlement_convention = None;
        }
        *self == refreshed
    }

    pub(crate) fn valid_price(&self, instruction: Instruction, price: i64) -> bool {
        price % self.precision.tick == 0
            && (price > 0
                || instruction.product != Product::Legacy
                    && self.asset == Some(ExecutionAsset::CommodityFuture))
    }

    pub(crate) fn valid_terms(&self, terms: Terms) -> bool {
        let shape = match terms.instruction.order_type {
            OrderType::Market => terms.limit.is_none() && terms.trigger.is_none(),
            OrderType::Limit => terms.limit.is_some() && terms.trigger.is_none(),
            OrderType::StopLimit => terms.limit.is_some() && terms.trigger.is_some(),
            OrderType::StopMarket => terms.limit.is_none() && terms.trigger.is_some(),
        };
        shape
            && terms.total > 0
            && terms.total % self.lot == 0
            && terms.total <= self.maximum
            && [terms.limit, terms.trigger]
                .into_iter()
                .flatten()
                .all(|p| self.valid_price(terms.instruction, p))
    }

    pub fn check(
        &self,
        terms: OrderRequest,
        instruction: Instruction,
        side: Side,
        exit: Option<Decimal>,
    ) -> Result<Terms, Denial> {
        let bad = |_| Denial::InvalidTerms;
        let total = self.precision.quantity(terms.quantity).map_err(bad)?;
        let scale = |price: Decimal| self.precision.price(price).map_err(bad);
        let limit = terms.limit.map(scale).transpose()?;
        let trigger = terms.trigger.map(scale).transpose()?;
        let reduce_from = exit
            .map(|value| value.at(self.precision.quantity_scale).map_err(bad))
            .transpose()?;
        let result = Terms {
            total,
            limit,
            trigger,
            instruction,
            reduce_from,
        };
        if !self.valid_terms(result)
            || matches!((side,trigger,limit),(Side::Buy,Some(t),Some(l)) if l<t)
            || matches!((side,trigger,limit),(Side::Sell,Some(t),Some(l)) if l>t)
            || reduce_from.is_some_and(|position| {
                position == 0
                    || position % self.lot != 0
                    || position.unsigned_abs() < total as u64
                    || (position > 0) != (side == Side::Sell)
            })
        {
            return Err(Denial::InvalidTerms);
        }
        Ok(result)
    }
}

#[derive(Clone, Copy)]
pub struct Route {
    pub provider: ProviderRoute,
    pub scope: Scope,
    pub catalog_age: Duration,
}

pub(crate) struct CatalogTerms {
    pub alias: String,
    pub publication: i64,
    pub currency: Uuid,
    pub segment: Uuid,
    pub venue: Uuid,
    pub precision: Precision,
    pub lot: i64,
    pub maximum: i64,
    pub multiplier: Decimal,
    pub asset: ExecutionAsset,
    pub settlement_currency: Option<Uuid>,
    pub settlement_convention: Option<Uuid>,
}

impl Route {
    pub(crate) fn terms(
        self,
        store: &CatalogStore,
        instrument: Uuid,
        listing: Uuid,
    ) -> Result<CatalogTerms, Denial> {
        if self.provider.purpose != ProviderPurpose::Execution {
            return Err(Denial::Mapping);
        }
        let catalog = store
            .acquire_fresh(self.catalog_age)
            .map_err(|_| Denial::StaleCatalog)?;
        let Resolution::Found(mapping) =
            catalog.provider_mapping(self.provider, instrument, Some(listing), self.scope)
        else {
            return Err(Denial::Mapping);
        };
        let listing = mapping.target.listing.ok_or(Denial::Mapping)?;
        let target = mapping.target.instrument;
        // Only explicitly designated exchange-traded fund units qualify here.
        if target.kind == Kind::FundUnit && target.product.as_deref() != Some("etf") {
            return Err(Denial::Specification);
        }
        let underlying = catalog.underlying(instrument).map(|u| u.asset_class);
        let asset =
            ExecutionAsset::from_catalog(target.kind, underlying).ok_or(Denial::Specification)?;
        let readiness = catalog.readiness(listing.id).ok_or(Denial::Specification)?;
        if readiness.expired || !readiness.specification_complete {
            return Err(Denial::Specification);
        }
        if listing.status != crate::runtime::ListingStatus::Active {
            return Err(Denial::Mapping);
        }
        let terms = catalog
            .listing_terms(listing.id)
            .ok_or(Denial::Specification)?;
        let decimal = |value: &sqlx::types::BigDecimal| {
            value
                .normalized()
                .to_plain_string()
                .parse::<Decimal>()
                .map_err(|_| Denial::Specification)
        };
        let precision = Precision::new(
            terms
                .price_scale
                .try_into()
                .map_err(|_| Denial::Specification)?,
            terms
                .quantity_scale
                .try_into()
                .map_err(|_| Denial::Specification)?,
            decimal(&terms.price_tick)?,
            decimal(&terms.quantity_step)?,
        )
        .map_err(|_| Denial::Specification)?;
        let (lot, maximum, multiplier) = if let Some(derivative) = catalog.contract(instrument) {
            let spec = derivative
                .specification
                .as_ref()
                .ok_or(Denial::Specification)?;
            let quantity = |value| {
                precision
                    .quantity(decimal(value)?)
                    .map_err(|_| Denial::Specification)
            };
            (
                quantity(&spec.lot_size)?,
                spec.quantity_freeze
                    .as_ref()
                    .map(quantity)
                    .transpose()?
                    .unwrap_or(i64::MAX),
                decimal(&spec.multiplier)?,
            )
        } else {
            (precision.step, i64::MAX, Decimal::new(1, 0))
        };
        if lot <= 0 || maximum < lot {
            return Err(Denial::Specification);
        }
        Ok(CatalogTerms {
            alias: mapping.value.to_owned(),
            publication: catalog.version().publication,
            currency: terms.quote_currency_id,
            segment: listing.segment_id,
            venue: listing.venue_id,
            precision,
            lot,
            maximum,
            multiplier,
            asset,
            settlement_currency: catalog
                .contract(instrument)
                .and_then(|d| d.specification.as_ref())
                .and_then(|s| s.settlement_currency_id),
            settlement_convention: terms.settlement_convention_id,
        })
    }
}
