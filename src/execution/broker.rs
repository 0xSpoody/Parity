use crate::market_data::Decimal;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    Account, ExecutionAsset, Instruction, OrderType, Product, Side, Status, Terms, Validity,
};

/// The bounded synthetic profile retains all reports for an order.
pub(crate) const REPORT_LIMIT: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Session {
    Available,
    Interrupted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capabilities {
    pub day_limit: bool,
    pub amend_total: bool,
    pub cancel: bool,
    pub lookup_by_command: bool,
    pub market: bool,
    pub stop_limit: bool,
    pub stop_market: bool,
    pub ioc: bool,
    pub financing: bool,
    pub signed_commodity_futures: bool,
    pub position_exit: bool,
}

impl Capabilities {
    pub fn permits(self, asset: ExecutionAsset, instruction: Instruction) -> bool {
        let kind = match instruction.order_type {
            OrderType::Limit => self.day_limit,
            OrderType::Market => self.market,
            OrderType::StopLimit => self.stop_limit,
            OrderType::StopMarket => self.stop_market,
        };
        let validity = match instruction.validity {
            Validity::Day => true,
            Validity::Ioc => self.ioc && !instruction.order_type.is_stop(),
            Validity::Gtc => false,
        };
        let product = match instruction.product {
            Product::Legacy => instruction == Instruction::default(),
            Product::Delivery => asset.cash(),
            Product::Intraday => true,
            Product::Financing => self.financing && asset == ExecutionAsset::Equity,
            Product::Carry => !asset.cash(),
        };
        let price_policy = asset != ExecutionAsset::CommodityFuture
            || instruction.product == Product::Legacy
            || self.signed_commodity_futures;
        kind && validity && product && price_policy
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum BrokerAction {
    Place { side: Side, terms: Terms },
    Amend { broker_order: Uuid, terms: Terms },
    Cancel { broker_order: Uuid },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Dispatch {
    pub account: Account,
    pub command: Uuid,
    pub listing: Uuid,
    pub currency: Uuid,
    pub quantity_scale: u8,
    pub signed_prices: bool,
    pub action: BrokerAction,
    pub sent_at: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    Margin,
    AlreadyClosed,
    InvalidTotal,
    Funds,
    Product,
    PositionChanged,
    TriggerAmendment,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fill {
    pub id: Uuid,
    pub quantity: i64,
    pub price: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Disposition {
    Accepted,
    Rejected(Rejection),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub account: Account,
    pub listing: Uuid,
    pub order: Uuid,
    pub venue_order: Option<Uuid>,
    pub sequence: i64,
    pub effective_at: DateTime<Utc>,
    pub terms_revision: i64,
    pub terms: Terms,
    pub status: Status,
    pub cumulative: i64,
    pub remaining: i64,
    pub fill: Option<Fill>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_observed: Option<i64>,
    pub outcome: Option<(Uuid, Disposition)>,
}

#[derive(Serialize, Deserialize)]
pub enum Response {
    Reports(Vec<Report>),
    /// The profile proves there was no external operation for this response.
    NotSent(PreSend),
    /// The request could have taken effect. The worker must never resubmit it.
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PreSend {
    Session,
    RateLimited,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct Lookup {
    pub account: Account,
    pub command: Option<Uuid>,
    pub broker_order: Option<Uuid>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReportedBalance {
    pub currency: Uuid,
    pub available_funds: Option<Decimal>,
    pub available_margin: Option<Decimal>,
    pub utilized_margin: Option<Decimal>,
    pub margin_requirement: Option<Decimal>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReportedPosition {
    pub listing: Uuid,
    pub currency: Uuid,
    pub product: Product,
    pub quantity: Decimal,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReportedHolding {
    pub listing: Uuid,
    pub currency: Uuid,
    pub quantity: Decimal,
}

/// Observations from the broker. These are neither Parity account balances
/// nor independently attested funds, positions or custody records.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AccountReport {
    pub account: Account,
    pub provider: Uuid,
    pub observed_at: DateTime<Utc>,
    pub balances: Vec<ReportedBalance>,
    pub positions: Vec<ReportedPosition>,
    pub holdings: Vec<ReportedHolding>,
}

/// A candidate exposes uncertainty explicitly. Recovery never assumes search
/// by client correlation or a guarantee of native submission idempotency.
pub trait Broker: Send + Sync {
    fn capabilities(&self) -> Capabilities;
    fn session(&self) -> Session;
    fn mutate(&self, request: Dispatch) -> impl Future<Output = Response> + Send;
    fn lookup(&self, request: Lookup) -> impl Future<Output = Option<Vec<Report>>> + Send;
    fn account_report(
        &self,
        account: Account,
        listing: Uuid,
    ) -> impl Future<Output = Option<AccountReport>> + Send;
}
