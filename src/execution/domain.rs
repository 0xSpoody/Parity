use std::{fmt, time::Duration};

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    market_data::{Decimal, Precision},
    runtime::{CatalogStore, ProviderPurpose, ProviderRoute, Resolution, Scope},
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
    Cancel {
        order: Uuid,
        expected: i64,
    },
}

impl Action {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Place { .. } => "place",
            Self::Amend { .. } => "amend",
            Self::Cancel { .. } => "cancel",
        }
    }

    pub(crate) fn target(&self) -> Option<(Uuid, i64)> {
        match self {
            Self::Place { .. } => None,
            Self::Amend {
                order, expected, ..
            }
            | Self::Cancel { order, expected } => Some((*order, *expected)),
        }
    }

    pub(crate) fn terms(&self) -> Option<RequestTerms> {
        match self {
            Self::Place { terms, .. } | Self::Amend { terms, .. } => Some(*terms),
            Self::Cancel { .. } => None,
        }
    }

    pub(crate) fn canonical(mut self) -> Self {
        match &mut self {
            Self::Place { terms, .. } | Self::Amend { terms, .. } => {
                terms.quantity = normalize(terms.quantity);
                terms.limit = normalize(terms.limit);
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
    pub limit: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Unreported,
    Registered,
    Working,
    Partial,
    Filled,
    Canceled,
    Expired,
    Rejected,
}

impl Status {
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
}

impl Binding {
    pub fn check(&self, terms: RequestTerms) -> Result<Terms, Denial> {
        let bad = |_| Denial::InvalidTerms;
        let total = self.precision.quantity(terms.quantity).map_err(bad)?;
        let limit = self.precision.price(terms.limit).map_err(bad)?;
        if total == 0 || total % self.lot != 0 || total > self.maximum || limit <= 0 {
            return Err(Denial::InvalidTerms);
        }
        Ok(Terms { total, limit })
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
        })
    }
}
