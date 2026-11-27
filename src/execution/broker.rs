use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Account, Side, Status, Terms};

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
}

#[derive(Clone, Copy, Debug, Serialize)]
pub enum BrokerAction {
    Place { side: Side, terms: Terms },
    Amend { broker_order: Uuid, terms: Terms },
    Cancel { broker_order: Uuid },
}

#[derive(Clone, Copy, Debug)]
pub struct Dispatch {
    pub account: Account,
    pub command: Uuid,
    pub listing: Uuid,
    pub action: BrokerAction,
    pub sent_at: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    Margin,
    AlreadyClosed,
    InvalidTotal,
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
    pub outcome: Option<(Uuid, Disposition)>,
}

pub enum Response {
    Reports(Vec<Report>),
    /// The profile proves there was no external operation for this response.
    NotSent(PreSend),
    /// The request could have taken effect. The worker must never resubmit it.
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreSend {
    Session,
    RateLimited,
}

#[derive(Clone, Copy)]
pub struct Lookup {
    pub account: Account,
    pub command: Option<Uuid>,
    pub broker_order: Option<Uuid>,
}

/// A candidate exposes uncertainty explicitly. Recovery never assumes search
/// by client correlation or a guarantee of native submission idempotency.
pub trait Broker: Send + Sync {
    fn capabilities(&self) -> Capabilities;
    fn session(&self) -> Session;
    fn mutate(&self, request: Dispatch) -> impl Future<Output = Response> + Send;
    fn lookup(&self, request: Lookup) -> impl Future<Output = Option<Vec<Report>>> + Send;
}
