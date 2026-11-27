//! Derived portfolio state. Financial evidence and continuity stay in the journal.
use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use super::{
    Accounting, Asset, Availability, Fault, FxMark, Mark, Position, PositionKey, Result, Scope,
    Valuation,
    amount::{exact, product, sub, sum},
    value_position,
};
use crate::market_data::{Decimal, Source};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PriceKey {
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub specification: Uuid,
}

impl PriceKey {
    fn position(key: PositionKey, row: &Position) -> Self {
        Self {
            instrument: key.instrument,
            listing: key.listing,
            specification: row.terms.specification,
        }
    }
}

impl From<Mark> for PriceKey {
    fn from(mark: Mark) -> Self {
        Self {
            instrument: mark.instrument,
            listing: mark.listing,
            specification: mark.specification,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Money {
    pub economic: i128,
    pub cash: i128,
    pub capital: i128,
    pub income: i128,
    pub realized_gross: i128,
    pub unrealized_gross: i128,
    pub long: i128,
    pub short: i128,
    pub notional: i128,
}

impl Money {
    fn combine(self, other: Self, op: fn(i128, i128) -> Result<i128>) -> Result<Self> {
        Ok(Self {
            economic: op(self.economic, other.economic)?,
            cash: op(self.cash, other.cash)?,
            capital: op(self.capital, other.capital)?,
            income: op(self.income, other.income)?,
            realized_gross: op(self.realized_gross, other.realized_gross)?,
            unrealized_gross: op(self.unrealized_gross, other.unrealized_gross)?,
            long: op(self.long, other.long)?,
            short: op(self.short, other.short)?,
            notional: op(self.notional, other.notional)?,
        })
    }

    fn convert(self, from: u8, scale: u8, rate: Option<Decimal>) -> Result<Self> {
        let cv = |amount| {
            let value = Decimal::new(amount, from);
            if let Some(rate) = rate {
                product(&[value, rate], scale)
            } else {
                exact(value, scale)
            }
        };
        Ok(Self {
            economic: cv(self.economic)?,
            cash: cv(self.cash)?,
            capital: cv(self.capital)?,
            income: cv(self.income)?,
            realized_gross: cv(self.realized_gross)?,
            unrealized_gross: cv(self.unrealized_gross)?,
            long: cv(self.long)?,
            short: cv(self.short)?,
            notional: cv(self.notional)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Coverage {
    Complete,
    Missing,
    Stale,
    Incomplete,
}

#[derive(Clone, Debug)]
pub struct Summary {
    pub scope: Scope,
    pub generation: Uuid,
    pub accounting: i64,
    pub market: u64,
    pub currency: Uuid,
    pub scale: u8,
    pub coverage: Coverage,
    /// Account totals comprise only priced contributions if coverage is incomplete.
    pub amounts: Option<Money>,
    pub cash_available: bool,
    pub priced_positions: usize,
    pub open_positions: usize,
    pub unpriced_exposure: usize,
    pub asset_value: BTreeMap<Asset, i128>,
}

#[derive(Clone, Copy, Debug)]
pub struct Holding {
    pub key: PositionKey,
    pub asset: Asset,
    pub currency: Uuid,
    pub units: Decimal,
    pub basis: Decimal,
    pub gross_realized: Decimal,
    pub local_value: Availability<Decimal>,
    pub local_unrealized: Availability<Decimal>,
    pub mark: Option<Mark>,
}

struct Row {
    position: Position,
    basis: i128,
    value: Option<Valuation>,
}

fn variable(asset: Asset, value: Option<Valuation>) -> Result<Money> {
    let Some(value) = value else {
        return Ok(Money::default());
    };
    let market = match asset {
        Asset::Future => value.notional,
        Asset::Option => 0,
        _ => value.value,
    };
    Ok(Money {
        economic: value.value,
        unrealized_gross: value.gross_unrealized,
        long: market.max(0),
        short: sub(0, market.min(0))?,
        notional: if asset == Asset::Future {
            value.notional
        } else {
            0
        },
        ..Money::default()
    })
}

#[derive(Clone, Copy, Default)]
struct Bucket {
    scale: u8,
    amounts: Money,
}

struct Book {
    scope: Scope,
    accounting: i64,
    market: u64,
    reporting: (Uuid, u8),
    rows: BTreeMap<PositionKey, Row>,
    buckets: BTreeMap<Uuid, Bucket>,
    classes: BTreeMap<(Uuid, Asset), (u8, i128)>,
    expiries: BTreeMap<DateTime<Utc>, usize>,
    missing: usize,
    incomplete: bool,
    unpriced_exposure: usize,
}

impl Book {
    fn bucket(&mut self, currency: Uuid, scale: u8) -> Result<&mut Bucket> {
        let bucket = self.buckets.entry(currency).or_insert(Bucket {
            scale,
            amounts: Money::default(),
        });
        if bucket.scale != scale {
            return Err(Fault::Conflict);
        }
        Ok(bucket)
    }

    fn set_expiry(&mut self, old: Option<Mark>, new: Option<Mark>) {
        let old = old.map(|mark| mark.fresh_until);
        let new = new.map(|mark| mark.fresh_until);
        if old == new {
            return;
        }
        // Preserve the existing tree node when changing the only price expiry.
        if let Some(expiry) = new {
            *self.expiries.entry(expiry).or_default() += 1;
        }
        if let Some(expiry) = old {
            let count = self.expiries.get_mut(&expiry).expect("tracked mark");
            *count -= 1;
            if *count == 0 {
                self.expiries.remove(&expiry);
            }
        }
    }

    fn view(
        &self,
        generation: Uuid,
        fx: &HashMap<(Uuid, Uuid), FxMark>,
        at: DateTime<Utc>,
    ) -> Result<Summary> {
        let (currency, scale) = self.reporting;
        let mut coverage = if self.incomplete {
            Coverage::Incomplete
        } else if self.missing > 0 {
            Coverage::Missing
        } else if self
            .expiries
            .first_key_value()
            .is_some_and(|(expiry, _)| *expiry < at)
        {
            Coverage::Stale
        } else {
            Coverage::Complete
        };
        let mut cash_available = true;
        let mut amounts = Money::default();
        for (&id, bucket) in &self.buckets {
            if bucket.amounts == Money::default() {
                continue;
            }
            let rate = if id == currency {
                None
            } else {
                match fx.get(&(id, currency)) {
                    Some(mark) if mark.fresh_until >= at && mark.effective_at <= at => {
                        Some(mark.rate)
                    }
                    other => {
                        if coverage == Coverage::Complete {
                            coverage = if other.is_some() {
                                Coverage::Stale
                            } else {
                                Coverage::Missing
                            };
                        }
                        cash_available = false;
                        continue;
                    }
                }
            };
            amounts = amounts.combine(bucket.amounts.convert(bucket.scale, scale, rate)?, sum)?;
        }
        let mut asset_value = BTreeMap::new();
        if coverage == Coverage::Complete {
            for (&(id, asset), &(precision, amount)) in &self.classes {
                let amount = Decimal::new(amount, precision);
                let converted = if id == currency {
                    exact(amount, scale)?
                } else {
                    let Some(mark) = fx
                        .get(&(id, currency))
                        .filter(|mark| mark.fresh_until >= at && mark.effective_at <= at)
                    else {
                        // FX can net to zero in a currency bucket while class values still require rates.
                        asset_value.clear();
                        break;
                    };
                    product(&[amount, mark.rate], scale)?
                };
                let prior = asset_value.entry(asset).or_default();
                *prior = sum(*prior, converted)?;
            }
        }
        Ok(Summary {
            scope: self.scope,
            generation,
            accounting: self.accounting,
            market: self.market,
            currency,
            scale,
            coverage,
            amounts: Some(amounts),
            cash_available,
            priced_positions: self.rows.len() - self.missing,
            open_positions: self.rows.len(),
            unpriced_exposure: self.unpriced_exposure,
            asset_value,
        })
    }
}

struct Pending {
    book: Uuid,
    key: PositionKey,
    value: Valuation,
    amounts: Money,
    class_value: i128,
}

pub struct LivePortfolios {
    generation: Uuid,
    source: Source,
    revision: u64,
    books: HashMap<Uuid, Book>,
    prices: HashMap<PriceKey, Mark>,
    fx: HashMap<(Uuid, Uuid), FxMark>,
    price_index: HashMap<PriceKey, Vec<(Uuid, PositionKey)>>,
    fx_index: HashMap<(Uuid, Uuid), Vec<Uuid>>,
    pending: Vec<Pending>,
    positions: usize,
}

impl LivePortfolios {
    pub fn new(generation: Uuid, source: Source) -> Result<Self> {
        if generation.is_nil() || source.provider.is_nil() || source.dataset.is_nil() {
            return Err(Fault::Invalid);
        }
        Ok(Self {
            generation,
            source,
            revision: 0,
            books: HashMap::new(),
            prices: HashMap::new(),
            fx: HashMap::new(),
            price_index: HashMap::new(),
            fx_index: HashMap::new(),
            pending: Vec::new(),
            positions: 0,
        })
    }

    /// Replace a complete authorized book projection at a journal checkpoint.
    pub fn install(
        &mut self,
        scope: Scope,
        revision: i64,
        currency: Uuid,
        scale: u8,
        state: &Accounting,
    ) -> Result<bool> {
        if scope.portfolio.is_nil()
            || currency.is_nil()
            || scale > 18
            || revision < 0
            || state.positions.len() > 10_000
            || state.cash.len() > 256
        {
            return Err(Fault::Invalid);
        }
        if let Some(prior) = self.books.get(&scope.portfolio) {
            if prior.scope != scope || prior.reporting != (currency, scale) {
                return Err(Fault::Scope);
            }
            if revision <= prior.accounting {
                return Ok(false);
            }
        } else if self.books.len() == 100_000 {
            return Err(Fault::RepairLimit);
        }
        let replaced = self
            .books
            .get(&scope.portfolio)
            .map_or(0, |book| book.rows.len());
        if self.positions - replaced + state.positions.len() > 1_000_000 {
            return Err(Fault::RepairLimit);
        }
        let next = self.revision.checked_add(1).ok_or(Fault::Overflow)?;
        let mut book = Book {
            scope,
            accounting: revision,
            market: next,
            reporting: (currency, scale),
            rows: BTreeMap::new(),
            buckets: BTreeMap::new(),
            classes: BTreeMap::new(),
            expiries: BTreeMap::new(),
            missing: 0,
            incomplete: state.unsupported_events > 0,
            unpriced_exposure: 0,
        };
        for (&id, cash) in &state.cash {
            let bucket = book.bucket(id, cash.scale)?;
            bucket.amounts = Money {
                economic: cash.balance,
                cash: cash.balance,
                capital: cash.capital,
                income: cash.income,
                ..Money::default()
            };
        }
        for (&key, position) in &state.positions {
            book.incomplete |= !position.charges_known;
            let bucket = book.bucket(position.terms.currency, position.terms.money_scale)?;
            bucket.amounts.realized_gross =
                sum(bucket.amounts.realized_gross, position.realized_gross)?;
            if position.units == 0 && position.unsettled == 0 {
                continue;
            }
            let owned = Position {
                lots: Default::default(),
                ..copy_position(position)
            };
            let price = self.prices.get(&PriceKey::position(key, position)).copied();
            let value = price
                .map(|mark| value_position(key, &owned, mark))
                .transpose()?;
            bucket.amounts = bucket
                .amounts
                .combine(variable(position.terms.asset, value)?, sum)?;
            let entry = book
                .classes
                .entry((position.terms.currency, position.terms.asset))
                .or_insert((position.terms.money_scale, 0));
            entry.1 = sum(entry.1, value.map_or(0, |x| x.value))?;
            book.missing += usize::from(value.is_none());
            book.unpriced_exposure += usize::from(position.terms.asset == Asset::Option);
            book.set_expiry(None, price);
            book.rows.insert(
                key,
                Row {
                    position: owned,
                    basis: position.net_basis()?,
                    value,
                },
            );
        }
        let stale = self.detach(scope.portfolio);
        for (&key, row) in &book.rows {
            self.price_index
                .entry(PriceKey::position(key, &row.position))
                .or_default()
                .push((scope.portfolio, key));
        }
        for &id in book.buckets.keys().filter(|&&id| id != currency) {
            self.fx_index
                .entry((id, currency))
                .or_default()
                .push(scope.portfolio);
        }
        self.books.insert(scope.portfolio, book);
        if let Some(stale) = stale {
            self.prune(&stale);
        }
        self.positions = self.positions - replaced + self.books[&scope.portfolio].rows.len();
        self.revision = next;
        Ok(true)
    }

    pub fn remove(&mut self, id: Uuid) {
        if let Some(book) = self.detach(id) {
            self.positions -= book.rows.len();
            self.prune(&book);
        }
    }

    fn detach(&mut self, id: Uuid) -> Option<Book> {
        let book = self.books.remove(&id)?;
        for (&key, row) in &book.rows {
            let index = PriceKey::position(key, &row.position);
            if let Some(edges) = self.price_index.get_mut(&index) {
                edges.retain(|&(book, k)| (book, k) != (id, key));
                if edges.is_empty() {
                    self.price_index.remove(&index);
                }
            }
        }
        for from in book.buckets.keys() {
            let index = (*from, book.reporting.0);
            if let Some(edges) = self.fx_index.get_mut(&index) {
                edges.retain(|&book| book != id);
                if edges.is_empty() {
                    self.fx_index.remove(&index);
                }
            }
        }
        Some(book)
    }

    fn prune(&mut self, book: &Book) {
        for (&key, row) in &book.rows {
            let key = PriceKey::position(key, &row.position);
            if !self.price_index.contains_key(&key) {
                self.prices.remove(&key);
            }
        }
        for &currency in book.buckets.keys() {
            let key = (currency, book.reporting.0);
            if !self.fx_index.contains_key(&key) {
                self.fx.remove(&key);
            }
        }
    }

    /// Generation replacement or revocation discards all observations and versions.
    /// Reinstallation from the authorized projection is required before publication.
    pub fn reset(&mut self, generation: Uuid, source: Source) -> Result<()> {
        *self = Self::new(generation, source)?;
        Ok(())
    }

    pub fn update_price(
        &mut self,
        generation: Uuid,
        mark: Mark,
        now: DateTime<Utc>,
    ) -> Result<usize> {
        if generation != self.generation || mark.source != self.source {
            return Err(Fault::Scope);
        }
        if mark.recorded_at > now || mark.effective_at > now || mark.fresh_until < mark.effective_at
        {
            return Err(Fault::Invalid);
        }
        let key = PriceKey::from(mark);
        let prior = self.prices.get(&key).copied();
        if let Some(prior) = &prior {
            let key_of = |m: &Mark| (m.effective_at, m.recorded_at, m.revision);
            if key_of(&mark) < key_of(prior) {
                return Ok(0);
            }
            if key_of(&mark) == key_of(prior) {
                if mark == *prior {
                    return Ok(0);
                }
                return Err(Fault::Conflict);
            }
        }
        let Some(edges) = self.price_index.get(&key) else {
            return Ok(0);
        };
        let next = self.revision.checked_add(1).ok_or(Fault::Overflow)?;
        self.pending.clear();
        let mut prior_book = None;
        let mut total = Money::default();
        let mut class_value = 0;
        // All edges for a single book are adjacent and share the same asset currency.
        for &(id, position) in edges {
            let book = &self.books[&id];
            let row = &book.rows[&position];
            if prior_book != Some(id) {
                total = book.buckets[&row.position.terms.currency].amounts;
                class_value =
                    book.classes[&(row.position.terms.currency, row.position.terms.asset)].1;
                prior_book = Some(id);
            }
            let value = value_position(position, &row.position, mark)?;
            class_value = sum(
                sub(class_value, row.value.map_or(0, |v| v.value))?,
                value.value,
            )?;
            total = total
                .combine(variable(row.position.terms.asset, row.value)?, sub)?
                .combine(variable(row.position.terms.asset, Some(value))?, sum)?;
            self.pending.push(Pending {
                book: id,
                key: position,
                value,
                amounts: total,
                class_value,
            });
        }
        for change in self.pending.drain(..) {
            let book = self.books.get_mut(&change.book).expect("indexed book");
            let row = book.rows.get_mut(&change.key).expect("indexed position");
            let currency = row.position.terms.currency;
            let asset = row.position.terms.asset;
            book.missing -= usize::from(row.value.replace(change.value).is_none());
            book.set_expiry(prior, Some(mark));
            book.buckets
                .get_mut(&currency)
                .expect("indexed denomination")
                .amounts = change.amounts;
            book.classes
                .get_mut(&(currency, asset))
                .expect("indexed asset class")
                .1 = change.class_value;
            book.market = next;
        }
        self.prices.insert(key, mark);
        self.revision = next;
        Ok(edges.len())
    }

    pub fn update_fx(
        &mut self,
        generation: Uuid,
        mark: FxMark,
        now: DateTime<Utc>,
    ) -> Result<usize> {
        if generation != self.generation || mark.source != self.source {
            return Err(Fault::Scope);
        }
        if mark.recorded_at > now
            || mark.effective_at > now
            || mark.fresh_until < mark.effective_at
            || mark.rate.coefficient <= 0
            || mark.rate.scale > 18
            || mark.from == mark.to
        {
            return Err(Fault::Invalid);
        }
        let key = (mark.from, mark.to);
        if let Some(prior) = self.fx.get(&key) {
            let clock = |m: &FxMark| (m.effective_at, m.recorded_at, m.revision);
            if clock(&mark) < clock(prior) || mark == *prior {
                return Ok(0);
            }
            if clock(&mark) == clock(prior) {
                return Err(Fault::Conflict);
            }
        }
        let Some(edges) = self.fx_index.get(&key) else {
            return Ok(0);
        };
        let next = self.revision.checked_add(1).ok_or(Fault::Overflow)?;
        for id in edges {
            self.books.get_mut(id).expect("indexed book").market = next;
        }
        self.fx.insert(key, mark);
        self.revision = next;
        Ok(edges.len())
    }

    pub fn summary(&self, scope: Scope, at: DateTime<Utc>) -> Result<Summary> {
        let book = self
            .books
            .get(&scope.portfolio)
            .filter(|book| book.scope == scope)
            .ok_or(Fault::Scope)?;
        book.view(self.generation, &self.fx, at)
    }

    pub fn holdings(
        &self,
        scope: Scope,
        after: Option<PositionKey>,
        limit: usize,
        at: DateTime<Utc>,
    ) -> Result<Vec<Holding>> {
        use std::ops::Bound::{Excluded, Unbounded};
        if !(1..=128).contains(&limit) {
            return Err(Fault::Invalid);
        }
        let book = self
            .books
            .get(&scope.portfolio)
            .filter(|book| book.scope == scope)
            .ok_or(Fault::Scope)?;
        Ok(book
            .rows
            .range((after.map_or(Unbounded, Excluded), Unbounded))
            .take(limit)
            .map(|(&key, row)| {
                let terms = row.position.terms;
                let mark = self
                    .prices
                    .get(&PriceKey::position(key, &row.position))
                    .copied();
                let val = |read: fn(Valuation) -> i128| {
                    if mark.is_some_and(|mark| mark.fresh_until < at) {
                        Availability::Stale
                    } else if let Some(value) = row.value {
                        Availability::Available(Decimal::new(read(value), terms.money_scale))
                    } else {
                        Availability::Missing
                    }
                };
                Holding {
                    key,
                    asset: terms.asset,
                    currency: terms.currency,
                    units: Decimal::new(row.position.units, terms.quantity_scale),
                    basis: Decimal::new(row.basis, terms.money_scale),
                    gross_realized: Decimal::new(row.position.realized_gross, terms.money_scale),
                    local_value: val(|x| x.value),
                    local_unrealized: val(|x| x.gross_unrealized),
                    mark: mark.filter(|mark| mark.fresh_until >= at),
                }
            })
            .collect())
    }

    pub fn dependent_listings(&self) -> HashSet<Option<Uuid>> {
        self.price_index.keys().map(|key| key.listing).collect()
    }
}

fn copy_position(position: &Position) -> Position {
    Position {
        terms: position.terms,
        units: position.units,
        gross_basis: position.gross_basis,
        open_charges: position.open_charges,
        realized_gross: position.realized_gross,
        realized_net: position.realized_net,
        charges_known: position.charges_known,
        unsettled: position.unsettled,
        lots: Default::default(),
    }
}
