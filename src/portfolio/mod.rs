mod amount;
pub mod analytics;
mod bond;
mod ledger;
pub mod live;
mod store;
mod valuation;

pub use bond::{CouponPeriod, DayCount};
pub use ledger::{
    Accounting, AccountingEffect, Action, Asset, Cash, CashEffect, CashKind, CorporateDates, Event,
    Fact, Lot, Policy, Position, PositionKey, Provenance, Terms, movement_history, reconstruct,
};
pub use store::{JournalEntry, PortfolioStore, Receipt, Scope, migrate_synthetic};
pub use valuation::{
    Availability, BrokerFinding, FindingKind, FxMark, Mark, MarkKind, Reconciliation, Valuation,
    ValuationBook, currency_translation, reconcile_holding, reconcile_position, value_position,
};

use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Invalid,
    Overflow,
    Scope,
    Conflict,
    Unsupported,
    MissingBasis,
    MissingSettlement,
    RepairLimit,
    Corrupt,
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "portfolio: {self:?}")
    }
}
impl std::error::Error for Fault {}
pub type Result<T> = std::result::Result<T, Fault>;
