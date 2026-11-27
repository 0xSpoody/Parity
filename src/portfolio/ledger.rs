use std::collections::{BTreeMap, HashMap, VecDeque};

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Fault, Result, amount::*};
use crate::{execution::Product, market_data::Decimal};

pub(crate) const MAX_LOTS: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    FifoV1,
    WeightedAverageV1,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Asset {
    Equity,
    FundNav,
    Trust,
    Bond,
    Future,
    Option,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct PositionKey {
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub book: u8,
}

impl PositionKey {
    pub const fn book(product: Product) -> u8 {
        match product {
            Product::Legacy => 0,
            Product::Delivery => 1,
            Product::Intraday => 2,
            Product::Financing => 3,
            Product::Carry => 4,
        }
    }

    fn valid(self) -> bool {
        !self.instrument.is_nil() && self.listing.is_none_or(|id| !id.is_nil()) && self.book <= 4
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Terms {
    pub asset: Asset,
    pub specification: Uuid,
    pub currency: Uuid,
    pub money_scale: u8,
    pub quantity_scale: u8,
    pub multiplier: Decimal,
}

impl Terms {
    pub(crate) fn validate(self) -> Result<()> {
        if self.specification.is_nil()
            || self.currency.is_nil()
            || self.quantity_scale > 18
            || self.money_scale > 18
            || self.multiplier.coefficient <= 0
            || self.multiplier.scale > 18
        {
            return Err(Fault::Invalid);
        }
        Ok(())
    }

    fn compatible(self, other: Self) -> bool {
        self.asset == other.asset
            && self.currency == other.currency
            && self.money_scale == other.money_scale
            && self.quantity_scale == other.quantity_scale
            && {
                let scale = self.multiplier.scale.max(other.multiplier.scale);
                exact(self.multiplier, scale)
                    .ok()
                    .zip(exact(other.multiplier, scale).ok())
                    .is_some_and(|(a, b)| a == b)
            }
    }

    pub(crate) fn value(self, quantity: i128, price: Decimal) -> Result<i128> {
        product(
            &[
                Decimal::new(quantity, self.quantity_scale),
                price,
                self.multiplier,
            ],
            self.money_scale,
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provenance {
    pub source: Uuid,
    pub external_id: String,
    pub evidence: String,
    pub observed_at: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CorporateDates {
    pub announced_at: Option<DateTime<Utc>>,
    pub ex_date: Option<NaiveDate>,
    pub record_date: Option<NaiveDate>,
    pub payment_date: Option<NaiveDate>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CashKind {
    Opening,
    Deposit,
    Withdrawal,
    Transfer,
    Fee,
    Tax,
    Dividend,
    Distribution,
    Interest,
    Coupon,
    CashInLieu,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Fact {
    Opening {
        key: PositionKey,
        terms: Terms,
        quantity: Decimal,
        gross: Decimal,
        charges: Decimal,
        acquired_at: DateTime<Utc>,
    },
    Trade {
        key: PositionKey,
        terms: Terms,
        quantity: Decimal,
        price: Decimal,
        charges: Option<Decimal>,
    },
    TransferIn {
        key: PositionKey,
        terms: Terms,
        quantity: Decimal,
        gross: Decimal,
        charges: Decimal,
        acquired_at: DateTime<Utc>,
        movement: Uuid,
    },
    TransferOut {
        key: PositionKey,
        terms: Terms,
        quantity: Decimal,
        gross: Decimal,
        charges: Decimal,
        movement: Uuid,
    },
    Cash {
        currency: Uuid,
        scale: u8,
        amount: Decimal,
        category: CashKind,
        movement: Option<Uuid>,
    },
    Income {
        key: PositionKey,
        currency: Uuid,
        scale: u8,
        amount: Decimal,
        category: CashKind,
        dates: CorporateDates,
    },
    Fx {
        from: Uuid,
        to: Uuid,
        from_scale: u8,
        to_scale: u8,
        sold: Decimal,
        received: Decimal,
        rate: Decimal,
    },
    Split {
        key: PositionKey,
        numerator: u32,
        denominator: u32,
        dates: CorporateDates,
    },
    Bonus {
        key: PositionKey,
        additional: u32,
        for_units: u32,
        dates: CorporateDates,
    },
    IdentityNotice {
        key: PositionKey,
        prior_identifier: String,
        replacement_identifier: String,
        dates: CorporateDates,
    },
    Variation {
        key: PositionKey,
        terms: Terms,
        settlement_price: Decimal,
        observed_cash: Decimal,
    },
    CloseContract {
        key: PositionKey,
        terms: Terms,
        close_price: Decimal,
        charges: Option<Decimal>,
    },
    Unsupported {
        key: Option<PositionKey>,
        classification: String,
        details: String,
        dates: Option<CorporateDates>,
    },
}

impl Fact {
    pub(crate) fn key(&self) -> Option<PositionKey> {
        match self {
            Self::Opening { key, .. }
            | Self::Trade { key, .. }
            | Self::TransferIn { key, .. }
            | Self::TransferOut { key, .. }
            | Self::Split { key, .. }
            | Self::Variation { key, .. }
            | Self::CloseContract { key, .. }
            | Self::Income { key, .. }
            | Self::IdentityNotice { key, .. }
            | Self::Bonus { key, .. } => Some(*key),
            Self::Unsupported { key, .. } => *key,
            _ => None,
        }
    }

    pub(crate) fn terms(&self) -> Option<Terms> {
        match self {
            Self::Opening { terms, .. }
            | Self::Trade { terms, .. }
            | Self::TransferIn { terms, .. }
            | Self::TransferOut { terms, .. }
            | Self::Variation { terms, .. }
            | Self::CloseContract { terms, .. } => Some(*terms),
            _ => None,
        }
    }

    pub(crate) fn currencies(&self) -> Vec<Uuid> {
        match self {
            Self::Cash { currency, .. } | Self::Income { currency, .. } => vec![*currency],
            Self::Fx { from, to, .. } => vec![*from, *to],
            _ => self
                .terms()
                .map(|terms| vec![terms.currency])
                .unwrap_or_default(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Apply { fact: Fact },
    Replace { previous: Uuid, fact: Fact },
    Reverse { previous: Uuid },
}

impl Action {
    pub(crate) fn previous(&self) -> Option<Uuid> {
        match self {
            Self::Apply { .. } => None,
            Self::Replace { previous, .. } | Self::Reverse { previous } => Some(*previous),
        }
    }

    pub(crate) fn fact(&self) -> Option<&Fact> {
        match self {
            Self::Apply { fact } | Self::Replace { fact, .. } => Some(fact),
            Self::Reverse { .. } => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub id: Uuid,
    pub version: u16,
    pub effective_at: DateTime<Utc>,
    pub ordinal: u32,
    pub trade_date: Option<NaiveDate>,
    pub settlement_date: Option<NaiveDate>,
    pub provenance: Provenance,
    pub action: Action,
}

impl Event {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != 1
            || self.id.is_nil()
            || self.provenance.source.is_nil()
            || !(1..=200).contains(&self.provenance.external_id.len())
            || !(1..=1024).contains(&self.provenance.evidence.len())
            || self.provenance.external_id.contains('\0')
            || self.provenance.evidence.contains('\0')
            || self.action.previous() == Some(self.id)
            || !self
                .effective_at
                .timestamp_subsec_nanos()
                .is_multiple_of(1_000)
            || !self
                .provenance
                .observed_at
                .timestamp_subsec_nanos()
                .is_multiple_of(1_000)
        {
            return Err(Fault::Invalid);
        }
        if let Some(fact) = self.action.fact() {
            if fact.key().is_some_and(|key| !key.valid()) {
                return Err(Fault::Invalid);
            }
            if let Some(terms) = fact.terms() {
                terms.validate()?;
            }
        }
        Ok(())
    }

    pub(crate) fn order(&self, root: Uuid) -> (DateTime<Utc>, u32, Uuid) {
        (self.effective_at, self.ordinal, root)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Lot {
    pub event: Uuid,
    pub acquired_at: DateTime<Utc>,
    pub units: i128,
    pub gross: i128,
    pub charges: i128,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Position {
    pub terms: Terms,
    pub units: i128,
    pub gross_basis: i128,
    pub open_charges: i128,
    pub realized_gross: i128,
    pub realized_net: i128,
    pub charges_known: bool,
    pub unsettled: i128,
    pub lots: VecDeque<Lot>,
}

impl Position {
    fn empty(terms: Terms) -> Self {
        Self {
            terms,
            units: 0,
            gross_basis: 0,
            open_charges: 0,
            realized_gross: 0,
            realized_net: 0,
            charges_known: true,
            unsettled: 0,
            lots: VecDeque::new(),
        }
    }

    pub fn net_basis(&self) -> Result<i128> {
        if self.units < 0 {
            sub(self.gross_basis, self.open_charges)
        } else {
            sum(self.gross_basis, self.open_charges)
        }
    }

    pub fn verified_realized_net(&self) -> Option<i128> {
        self.charges_known.then_some(self.realized_net)
    }

    fn clone_for(&self, fact: &Fact) -> Self {
        let extends = match fact {
            Fact::Opening { .. } | Fact::TransferIn { .. } => true,
            Fact::Trade { quantity, .. } => self.units.signum() == quantity.coefficient.signum(),
            _ => false,
        };
        if !extends || self.lots.len() == MAX_LOTS {
            return self.clone();
        }
        let mut lots = VecDeque::with_capacity(self.lots.len() + 1);
        lots.extend(self.lots.iter().cloned());
        Self {
            terms: self.terms,
            units: self.units,
            gross_basis: self.gross_basis,
            open_charges: self.open_charges,
            realized_gross: self.realized_gross,
            realized_net: self.realized_net,
            charges_known: self.charges_known,
            unsettled: self.unsettled,
            lots,
        }
    }

    fn acquire(&mut self, lot: Lot) -> Result<()> {
        if self.lots.len() >= MAX_LOTS {
            return Err(Fault::RepairLimit);
        }
        self.units = sum(self.units, lot.units)?;
        self.gross_basis = sum(self.gross_basis, lot.gross)?;
        self.open_charges = sum(self.open_charges, lot.charges)?;
        if self
            .lots
            .back()
            .is_none_or(|prior| prior.acquired_at <= lot.acquired_at)
        {
            self.lots.push_back(lot);
        } else {
            let index = self
                .lots
                .partition_point(|prior| prior.acquired_at <= lot.acquired_at);
            self.lots.insert(index, lot);
        }
        Ok(())
    }

    fn release(&mut self, amount: i128, policy: Policy) -> Result<(i128, i128)> {
        let size = absolute(self.units)?;
        let direction = self.units.signum();
        let weighted = if policy == Policy::WeightedAverageV1 {
            Some((
                portion(self.gross_basis, amount, size)?,
                portion(self.open_charges, amount, size)?,
            ))
        } else {
            None
        };
        let mut left = amount;
        let mut basis = (0, 0);
        while left != 0 {
            let lot = self.lots.front_mut().ok_or(Fault::Corrupt)?;
            let open = absolute(lot.units)?;
            let close = open.min(left);
            if weighted.is_none() {
                let gross = portion(lot.gross, close, open)?;
                let charges = portion(lot.charges, close, open)?;
                lot.gross = sub(lot.gross, gross)?;
                lot.charges = sub(lot.charges, charges)?;
                basis = (sum(basis.0, gross)?, sum(basis.1, charges)?);
            }
            lot.units -= close * direction;
            left -= close;
            if lot.units == 0 {
                self.lots.pop_front();
            }
        }
        let basis = weighted.unwrap_or(basis);
        self.units = sub(self.units, amount * direction)?;
        self.gross_basis = sub(self.gross_basis, basis.0)?;
        self.open_charges = sub(self.open_charges, basis.1)?;
        if weighted.is_some() && self.units != 0 {
            self.rebase_weighted_lots()?;
        }
        Ok(basis)
    }

    fn rebase_weighted_lots(&mut self) -> Result<()> {
        let count = self.lots.len() as i128;
        if count == 0 {
            return Err(Fault::Corrupt);
        }
        let (mut gross, mut charges) = (self.gross_basis, self.open_charges);
        // Equal quantities with no remainder produce the same exact share in
        // every iteration of the general rule, including on short positions.
        if self.units % count == 0 && gross % count == 0 && charges % count == 0 {
            let units = self.units / count;
            if self.lots.iter().all(|lot| lot.units == units) {
                let (gross, charges) = (gross / count, charges / count);
                for lot in &mut self.lots {
                    lot.gross = gross;
                    lot.charges = charges;
                }
                return Ok(());
            }
        }
        let mut remaining_units = absolute(self.units)?;
        for lot in &mut self.lots {
            let units = absolute(lot.units)?;
            lot.gross = portion(gross, units, remaining_units)?;
            lot.charges = portion(charges, units, remaining_units)?;
            gross = sub(gross, lot.gross)?;
            charges = sub(charges, lot.charges)?;
            remaining_units -= units;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Cash {
    pub scale: u8,
    pub balance: i128,
    pub capital: i128,
    pub transfers: i128,
    pub income: i128,
    pub charges: i128,
    pub trade: i128,
    pub variation: i128,
    pub conversion: i128,
}

#[derive(Clone, Copy)]
enum Flow {
    Capital,
    Transfer,
    Income,
    Charge,
    Trade,
    Variation,
    Conversion,
}

impl Cash {
    fn empty(scale: u8) -> Self {
        Self {
            scale,
            balance: 0,
            capital: 0,
            transfers: 0,
            income: 0,
            charges: 0,
            trade: 0,
            variation: 0,
            conversion: 0,
        }
    }

    fn record(&mut self, scale: u8, value: i128, flow: Flow) -> Result<()> {
        if scale != self.scale {
            return Err(Fault::Conflict);
        }
        self.balance = sum(self.balance, value)?;
        let field = match flow {
            Flow::Capital => &mut self.capital,
            Flow::Transfer => &mut self.transfers,
            Flow::Income => &mut self.income,
            Flow::Charge => &mut self.charges,
            Flow::Trade => &mut self.trade,
            Flow::Variation => &mut self.variation,
            Flow::Conversion => &mut self.conversion,
        };
        *field = sum(*field, value)?;
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Accounting {
    pub policy: Policy,
    pub positions: BTreeMap<PositionKey, Position>,
    pub cash: BTreeMap<Uuid, Cash>,
    pub unsupported_events: u64,
}

fn absolute(value: i128) -> Result<i128> {
    value.checked_abs().ok_or(Fault::Overflow)
}

impl Accounting {
    pub fn new(policy: Policy) -> Self {
        Self {
            policy,
            positions: BTreeMap::new(),
            cash: BTreeMap::new(),
            unsupported_events: 0,
        }
    }

    /// Apply one already ordered active event. The journal resolves identity, revisions and ordering.
    pub fn apply(&mut self, event: &Event) -> Result<()> {
        event.validate()?;
        let fact = event.action.fact().ok_or(Fault::Invalid)?;
        let key = fact.key();
        let mut position = key.and_then(|key| {
            self.positions
                .get(&key)
                .map(|position| position.clone_for(fact))
        });
        let mut cash = BTreeMap::new();
        for currency in fact.currencies() {
            if let Some(prior) = self.cash.get(&currency) {
                cash.insert(currency, prior.clone());
            }
        }
        let mut unsupported = self.unsupported_events;
        self.apply_local(event, fact, &mut position, &mut cash, &mut unsupported)?;
        if let Some((key, value)) = key.zip(position) {
            self.positions.insert(key, value);
        }
        self.cash.extend(cash);
        self.unsupported_events = unsupported;
        Ok(())
    }

    pub(crate) fn apply_local(
        &self,
        event: &Event,
        fact: &Fact,
        position: &mut Option<Position>,
        cash: &mut BTreeMap<Uuid, Cash>,
        unsupported: &mut u64,
    ) -> Result<()> {
        let mut record = |currency, scale, value, flow| {
            if Uuid::is_nil(&currency) || scale > 18 {
                return Err(Fault::Invalid);
            }
            cash.entry(currency)
                .or_insert_with(|| Cash::empty(scale))
                .record(scale, value, flow)
        };
        if let Some(terms) = fact.terms() {
            let current = position.get_or_insert_with(|| Position::empty(terms));
            if !current.terms.compatible(terms) {
                return Err(Fault::Conflict);
            }
            current.terms = terms;
        }
        match fact {
            Fact::Opening {
                terms,
                quantity,
                gross,
                charges,
                acquired_at,
                ..
            }
            | Fact::TransferIn {
                terms,
                quantity,
                gross,
                charges,
                acquired_at,
                ..
            } => {
                if *acquired_at > event.effective_at
                    || matches!(fact, Fact::TransferIn { movement, .. } if movement.is_nil())
                {
                    return Err(Fault::Invalid);
                }
                let pos = position.as_mut().ok_or(Fault::Corrupt)?;
                let units = exact(*quantity, terms.quantity_scale)?;
                let gross = exact(*gross, terms.money_scale)?;
                let charges = exact(*charges, terms.money_scale)?;
                if units == 0
                    || charges < 0
                    || (gross < 0 && terms.asset != Asset::Future)
                    || (pos.units != 0 && pos.units.signum() != units.signum())
                {
                    return Err(Fault::Invalid);
                }
                absolute(units)?;
                pos.acquire(Lot {
                    event: event.id,
                    acquired_at: *acquired_at,
                    units,
                    gross,
                    charges,
                })?;
            }
            Fact::TransferOut {
                terms,
                quantity,
                gross,
                charges,
                movement,
                ..
            } => {
                if movement.is_nil() || terms.asset == Asset::Future {
                    return Err(Fault::Unsupported);
                }
                let pos = position.as_mut().ok_or(Fault::Corrupt)?;
                let units = exact(*quantity, terms.quantity_scale)?;
                if units == 0
                    || units.signum() != pos.units.signum()
                    || absolute(units)? > absolute(pos.units)?
                {
                    return Err(Fault::MissingBasis);
                }
                let expected = (
                    exact(*gross, terms.money_scale)?,
                    exact(*charges, terms.money_scale)?,
                );
                if pos.release(absolute(units)?, self.policy)? != expected {
                    return Err(Fault::Conflict);
                }
            }
            Fact::Trade {
                terms,
                quantity,
                price,
                charges,
                ..
            } => {
                if price.coefficient == 0 && terms.asset != Asset::Future {
                    return Err(Fault::Invalid);
                }
                let pos = position.as_mut().ok_or(Fault::Corrupt)?;
                let units = exact(*quantity, terms.quantity_scale)?;
                let (trade, fee) = apply_trade(pos, self.policy, event, units, *price, *charges)?;
                if terms.asset != Asset::Future {
                    record(terms.currency, terms.money_scale, trade, Flow::Trade)?;
                }
                if fee != 0 {
                    record(
                        terms.currency,
                        terms.money_scale,
                        sub(0, fee)?,
                        Flow::Charge,
                    )?;
                }
            }
            Fact::Cash {
                currency,
                scale,
                amount,
                category,
                movement,
            } => {
                let value = exact(*amount, *scale)?;
                let flow = match category {
                    CashKind::Opening => Flow::Capital,
                    CashKind::Deposit if value > 0 => Flow::Capital,
                    CashKind::Withdrawal if value < 0 => Flow::Capital,
                    CashKind::Transfer if movement.is_some_and(|id| !id.is_nil()) => Flow::Transfer,
                    CashKind::Fee | CashKind::Tax if value < 0 => Flow::Charge,
                    CashKind::Dividend
                    | CashKind::Distribution
                    | CashKind::Interest
                    | CashKind::Coupon
                    | CashKind::CashInLieu => Flow::Income,
                    _ => return Err(Fault::Invalid),
                };
                if value == 0 || (*category != CashKind::Transfer && movement.is_some()) {
                    return Err(Fault::Invalid);
                }
                record(*currency, *scale, value, flow)?;
            }
            Fact::Income {
                currency,
                scale,
                amount,
                category,
                ..
            } => {
                if !matches!(
                    category,
                    CashKind::Dividend
                        | CashKind::Distribution
                        | CashKind::Interest
                        | CashKind::Coupon
                        | CashKind::CashInLieu
                ) {
                    return Err(Fault::Invalid);
                }
                let value = exact(*amount, *scale)?;
                if value == 0 {
                    return Err(Fault::Invalid);
                }
                record(*currency, *scale, value, Flow::Income)?;
            }
            Fact::Fx {
                from,
                to,
                from_scale,
                to_scale,
                sold,
                received,
                rate,
            } => {
                let sold = exact(*sold, *from_scale)?;
                let received = exact(*received, *to_scale)?;
                if from == to
                    || sold <= 0
                    || received <= 0
                    || rate.coefficient <= 0
                    || product(&[Decimal::new(sold, *from_scale), *rate], *to_scale)? != received
                {
                    return Err(Fault::Invalid);
                }
                record(*from, *from_scale, -sold, Flow::Conversion)?;
                record(*to, *to_scale, received, Flow::Conversion)?;
            }
            Fact::Split {
                numerator,
                denominator,
                ..
            } => {
                change_units(position, *numerator, *denominator)?;
            }
            Fact::Bonus {
                additional,
                for_units,
                ..
            } => {
                if *additional == 0 {
                    return Err(Fault::Invalid);
                }
                change_units(
                    position,
                    additional.checked_add(*for_units).ok_or(Fault::Overflow)?,
                    *for_units,
                )?;
            }
            Fact::IdentityNotice {
                prior_identifier,
                replacement_identifier,
                ..
            } => {
                if prior_identifier == replacement_identifier
                    || [prior_identifier, replacement_identifier]
                        .iter()
                        .any(|value| {
                            value.trim().is_empty() || value.len() > 200 || value.contains('\0')
                        })
                {
                    return Err(Fault::Invalid);
                }
            }
            Fact::Variation {
                terms,
                settlement_price,
                observed_cash,
                ..
            } => {
                if terms.asset != Asset::Future {
                    return Err(Fault::Unsupported);
                }
                let pos = position.as_mut().ok_or(Fault::Corrupt)?;
                let mut new_basis = 0;
                for lot in &mut pos.lots {
                    lot.gross = terms.value(absolute(lot.units)?, *settlement_price)?;
                    new_basis = sum(new_basis, lot.gross)?;
                }
                let movement = sub(new_basis, pos.gross_basis)?;
                let open_pnl = if pos.units < 0 {
                    sub(0, movement)?
                } else {
                    movement
                };
                let total = sum(pos.unsettled, open_pnl)?;
                if total != exact(*observed_cash, terms.money_scale)? {
                    return Err(Fault::Conflict);
                }
                pos.gross_basis = new_basis;
                pos.unsettled = 0;
                pos.realized_gross = sum(pos.realized_gross, open_pnl)?;
                pos.realized_net = sum(pos.realized_net, open_pnl)?;
                record(terms.currency, terms.money_scale, total, Flow::Variation)?;
            }
            Fact::CloseContract {
                terms,
                close_price,
                charges,
                ..
            } => {
                let pos = position.as_mut().ok_or(Fault::Corrupt)?;
                if !matches!(terms.asset, Asset::Option | Asset::Future | Asset::Bond) {
                    return Err(Fault::Unsupported);
                }
                let units = sub(0, pos.units)?;
                if units == 0 {
                    return Err(Fault::MissingBasis);
                }
                let (trade, fee) =
                    apply_trade(pos, self.policy, event, units, *close_price, *charges)?;
                if terms.asset != Asset::Future {
                    record(terms.currency, terms.money_scale, trade, Flow::Trade)?;
                }
                if fee != 0 {
                    record(
                        terms.currency,
                        terms.money_scale,
                        sub(0, fee)?,
                        Flow::Charge,
                    )?;
                }
            }
            Fact::Unsupported {
                classification,
                details,
                ..
            } => {
                if !(1..=120).contains(&classification.len())
                    || !(1..=4096).contains(&details.len())
                {
                    return Err(Fault::Invalid);
                }
                *unsupported = unsupported.checked_add(1).ok_or(Fault::Overflow)?;
            }
        }
        Ok(())
    }
}

fn change_units(position: &mut Option<Position>, numerator: u32, denominator: u32) -> Result<()> {
    if numerator == 0 || denominator == 0 {
        return Err(Fault::Invalid);
    }
    let pos = position.as_mut().ok_or(Fault::MissingBasis)?;
    if !matches!(
        pos.terms.asset,
        Asset::Equity | Asset::Trust | Asset::FundNav
    ) {
        return Err(Fault::Unsupported);
    }
    let scaled = |units: i128| -> Result<i128> {
        let value = units
            .checked_mul(i128::from(numerator))
            .ok_or(Fault::Overflow)?;
        if value % i128::from(denominator) != 0 {
            return Err(Fault::MissingSettlement);
        }
        Ok(value / i128::from(denominator))
    };
    pos.units = scaled(pos.units)?;
    for lot in &mut pos.lots {
        lot.units = scaled(lot.units)?;
    }
    Ok(())
}

fn apply_trade(
    pos: &mut Position,
    policy: Policy,
    event: &Event,
    units: i128,
    price: Decimal,
    charges: Option<Decimal>,
) -> Result<(i128, i128)> {
    let terms = pos.terms;
    let quantity = absolute(units)?;
    if quantity == 0 || (price.coefficient < 0 && terms.asset != Asset::Future) {
        return Err(Fault::Invalid);
    }
    let amount = terms.value(quantity, price)?;
    let charge = if let Some(charges) = charges {
        exact(charges, terms.money_scale)?
    } else {
        pos.charges_known = false;
        0
    };
    if charge < 0 {
        return Err(Fault::Invalid);
    }
    let closed = if pos.units.signum() == -units.signum() {
        quantity.min(absolute(pos.units)?)
    } else {
        0
    };
    let close_value = portion(amount, closed, quantity)?;
    let close_fee = portion(charge, closed, quantity)?;
    if closed > 0 {
        let (basis, basis_fee) = pos.release(closed, policy)?;
        let realized = if units < 0 {
            sub(close_value, basis)?
        } else {
            sub(basis, close_value)?
        };
        pos.realized_gross = sum(pos.realized_gross, realized)?;
        pos.realized_net = sum(pos.realized_net, sub(sub(realized, basis_fee)?, close_fee)?)?;
        if terms.asset == Asset::Future {
            pos.unsettled = sum(pos.unsettled, realized)?;
        }
    }
    let open = (quantity - closed) * units.signum();
    if open != 0 {
        pos.acquire(Lot {
            event: event.id,
            acquired_at: event.effective_at,
            units: open,
            gross: sub(amount, close_value)?,
            charges: sub(charge, close_fee)?,
        })?;
    }
    Ok((if units > 0 { sub(0, amount)? } else { amount }, charge))
}

pub(super) fn active_events<'a>(
    events: impl IntoIterator<Item = (&'a Event, DateTime<Utc>)>,
    effective_through: DateTime<Utc>,
    recorded_through: DateTime<Utc>,
) -> Result<Vec<(Uuid, &'a Event)>> {
    let mut heads: HashMap<Uuid, (Uuid, &Event)> = HashMap::new();
    let mut identities = std::collections::HashSet::new();
    let mut external = std::collections::HashSet::new();
    for (event, recorded) in events {
        if recorded > recorded_through {
            continue;
        }
        event.validate()?;
        if !identities.insert(event.id)
            || !external.insert((
                event.provenance.source,
                event.provenance.external_id.as_str(),
            ))
        {
            return Err(Fault::Conflict);
        }
        let root = match event.action.previous() {
            None => event.id,
            Some(previous) => heads.remove(&previous).ok_or(Fault::Conflict)?.0,
        };
        heads.insert(event.id, (root, event));
    }
    let mut active: Vec<_> = heads
        .into_values()
        .filter(|(_, event)| {
            event.effective_at <= effective_through && event.action.fact().is_some()
        })
        .collect();
    active.sort_unstable_by_key(|(root, event)| event.order(*root));
    Ok(active)
}

/// Events must be provided in journal sequence. Effective and recorded cutoffs are inclusive.
pub fn reconstruct<'a>(
    policy: Policy,
    events: impl IntoIterator<Item = (&'a Event, DateTime<Utc>)>,
    effective_through: DateTime<Utc>,
    recorded_through: DateTime<Utc>,
) -> Result<Accounting> {
    let mut result = Accounting::new(policy);
    for (_, event) in active_events(events, effective_through, recorded_through)? {
        result.apply(event)?;
    }
    Ok(result)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AccountingEffect {
    pub event: Uuid,
    pub key: Option<PositionKey>,
    pub order: (DateTime<Utc>, u32, Uuid),
    pub realized_gross: Option<Decimal>,
    pub realized_net: Option<Decimal>,
    pub cash: Vec<CashEffect>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CashEffect {
    pub currency: Uuid,
    pub before: Option<Cash>,
    pub after: Cash,
}

/// A bounded page of financial effects under one effective/recorded cutoff pair.
/// The order cursor includes the immutable revision root so corrections do not create ties.
pub fn movement_history<'a>(
    policy: Policy,
    events: impl IntoIterator<Item = (&'a Event, DateTime<Utc>)>,
    effective_through: DateTime<Utc>,
    recorded_through: DateTime<Utc>,
    after: Option<(DateTime<Utc>, u32, Uuid)>,
    limit: u16,
) -> Result<Vec<AccountingEffect>> {
    if !(1..=512).contains(&limit) {
        return Err(Fault::Invalid);
    }
    let mut result = Accounting::new(policy);
    let mut page = Vec::with_capacity(usize::from(limit));
    for (root, event) in active_events(events, effective_through, recorded_through)? {
        let order = event.order(root);
        if after.is_some_and(|cursor| order <= cursor) {
            result.apply(event)?;
            continue;
        }
        let fact = event.action.fact().ok_or(Fault::Corrupt)?;
        let key = fact.key();
        let prior = key.and_then(|key| result.positions.get(&key));
        let (gross, net) = prior.map_or((0, Some(0)), |pos| {
            (pos.realized_gross, pos.verified_realized_net())
        });
        let currencies = fact.currencies();
        let earlier: Vec<_> = currencies
            .iter()
            .map(|currency| result.cash.get(currency).cloned())
            .collect();
        result.apply(event)?;
        let position = key.and_then(|key| result.positions.get(&key));
        let gross = position
            .map(|pos| {
                sub(pos.realized_gross, gross)
                    .map(|value| Decimal::new(value, pos.terms.money_scale))
            })
            .transpose()?;
        let net = position
            .zip(net)
            .and_then(|(pos, old)| {
                pos.verified_realized_net()
                    .map(|value| (value, old, pos.terms.money_scale))
            })
            .map(|(new, old, scale)| sub(new, old).map(|value| Decimal::new(value, scale)))
            .transpose()?;
        let cash = currencies
            .into_iter()
            .zip(earlier)
            .filter_map(|(currency, before)| {
                let after = result.cash.get(&currency)?;
                (before.as_ref() != Some(after)).then(|| CashEffect {
                    currency,
                    before,
                    after: after.clone(),
                })
            })
            .collect();
        page.push(AccountingEffect {
            event: event.id,
            key,
            order,
            realized_gross: gross,
            realized_net: net,
            cash,
        });
        if page.len() == usize::from(limit) {
            break;
        }
    }
    Ok(page)
}

#[cfg(test)]
mod profile {
    use std::{hint::black_box, time::Instant};

    use super::*;

    #[test]
    #[ignore = "isolated release timing of weighted-average disposal components"]
    fn weighted_disposal_components() {
        const SAMPLES: usize = 20_000;
        let at = DateTime::UNIX_EPOCH;
        let terms = Terms {
            asset: Asset::Equity,
            specification: Uuid::from_u128(1),
            currency: Uuid::from_u128(2),
            money_scale: 2,
            quantity_scale: 2,
            multiplier: Decimal::new(1, 0),
        };
        for count in [1, 10, 100, 1000] {
            let mut position = Position::empty(terms);
            for i in 0..count {
                position
                    .acquire(Lot {
                        event: Uuid::from_u128(10 + i),
                        acquired_at: at,
                        units: 100,
                        gross: 9900,
                        charges: 1,
                    })
                    .unwrap();
            }
            let mut stages = [
                Vec::with_capacity(SAMPLES),
                Vec::with_capacity(SAMPLES),
                Vec::with_capacity(SAMPLES),
            ];
            for _ in 0..SAMPLES {
                let tick = Instant::now();
                let mut fifo = black_box(position.clone());
                stages[0].push(tick.elapsed().as_nanos());
                let mut weighted = position.clone();
                let tick = Instant::now();
                assert_eq!(
                    black_box(fifo.release(100, Policy::FifoV1)).unwrap(),
                    (9900, 1)
                );
                stages[1].push(tick.elapsed().as_nanos());
                let tick = Instant::now();
                assert_eq!(
                    black_box(weighted.release(100, Policy::WeightedAverageV1)).unwrap(),
                    (9900, 1)
                );
                stages[2].push(tick.elapsed().as_nanos());
                assert_eq!(fifo, weighted);
            }
            for (name, ns) in ["clone_position", "fifo_release", "weighted_release"]
                .into_iter()
                .zip(&mut stages)
            {
                ns.sort_unstable();
                let p = |rank: usize| ns[(SAMPLES * rank).div_ceil(100) - 1];
                println!(
                    "PORTFOLIO_PROFILE lots={count} stage={name} n={SAMPLES} p50_ns={} p95_ns={} p99_ns={} max_ns={}",
                    p(50),
                    p(95),
                    p(99),
                    p(100)
                );
            }
        }
    }
}
