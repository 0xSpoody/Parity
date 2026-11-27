use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{
    Analysis, BookRevision, DatedCash, ExternalFlow, FlowBoundary, InvestmentPeriod, Issue,
    MAX_SAMPLES, Period, ReturnConvention, ReturnObservation, ReturnSeries, YieldRoot, xirr,
};
use crate::{
    analytics::SeriesKey,
    execution::{Account, Principal},
    history::{Access, GrantUse, HistoryError, HistoryService},
    market_data::Decimal,
    portfolio::{
        Accounting, Asset, CashKind, Event, Fact, FxMark, JournalEntry, Mark, Policy,
        PortfolioStore, PositionKey, Scope, Valuation, ValuationBook,
        amount::{exact, product, sub, sum},
        ledger::active_events,
        value_position,
    },
};

#[cfg(test)]
mod tests;

pub(in crate::portfolio) struct CapturedJournal {
    pub revision: BookRevision,
    pub policy: Policy,
    pub entries: Vec<JournalEntry>,
}

#[derive(Clone, Copy, Debug)]
pub enum Knowledge {
    /// Use only information recorded at or before each valuation cut.
    AsKnown,
    /// Rebuild every valuation with the same, explicitly disclosed later cutoff.
    Restated { known_through: DateTime<Utc> },
}

impl Knowledge {
    fn at(self, effective: DateTime<Utc>) -> DateTime<Utc> {
        match self {
            Self::AsKnown => effective,
            Self::Restated { known_through } => known_through,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReportingCurrency {
    pub id: Uuid,
    pub scale: u8,
}

impl ReportingCurrency {
    pub(super) fn validate(self) -> Analysis<()> {
        if self.id.is_nil() || self.scale > 18 {
            Err(Issue::Invalid)
        } else {
            Ok(())
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SourceUse {
    pub series: SeriesKey,
    pub raw: bool,
    pub fx_pair: Option<(Uuid, Uuid)>,
}

/// Trusted history adapter input. Its rows must originate in the identified
/// sources and carry the original recorded/effective timestamps. The host
/// supplies the same account access policy used for history reads.
pub struct HistoricalEvidence<'a> {
    pub account: Account,
    pub access: &'a Access,
    pub authorization: &'a HistoryService,
    pub series: &'a [SourceUse],
    pub marks: &'a [Mark],
    pub fx: &'a [FxMark],
}

#[derive(Clone, Copy, Debug)]
pub enum AnalyticalUse {
    Internal,
    Display,
}

pub struct HistoricalRequest<'a> {
    pub scopes: &'a [Scope],
    pub cuts: &'a [DateTime<Utc>],
    pub knowledge: Knowledge,
    pub currency: ReportingCurrency,
    pub evidence: &'a [HistoricalEvidence<'a>],
    pub operation: AnalyticalUse,
}

#[derive(Clone, Debug)]
pub struct ValuationPoint {
    pub effective: DateTime<Utc>,
    pub known: DateTime<Utc>,
    pub value: Analysis<Decimal>,
    pub provisional: bool,
}

#[derive(Debug)]
pub struct AccountValuation {
    pub scope: Scope,
    pub accounting: Accounting,
    /// Matched rows with intact local position value, P&L and notional.
    pub positions: BTreeMap<PositionKey, (Mark, Valuation)>,
    pub conversion: BTreeMap<Uuid, FxMark>,
}

#[derive(Debug)]
pub struct HistoricalValuation {
    pub revisions: Vec<BookRevision>,
    pub knowledge: Knowledge,
    pub currency: ReportingCurrency,
    pub points: Vec<ValuationPoint>,
    pub final_accounts: Vec<AccountValuation>,
    pub external_flows: Analysis<Vec<ExternalFlow>>,
}

impl HistoricalValuation {
    pub fn period(&self) -> Analysis<InvestmentPeriod> {
        let a = self.points.first().ok_or(Issue::Insufficient)?;
        let b = self.points.last().ok_or(Issue::Insufficient)?;
        Ok(InvestmentPeriod {
            period: Period::new(a.effective, b.effective)?,
            opening: exact(a.value?, self.currency.scale)?,
            closing: exact(b.value?, self.currency.scale)?,
        })
    }

    pub fn net_total_returns(&self, boundaries: &[FlowBoundary]) -> Analysis<ReturnSeries> {
        let flows = self.external_flows.as_ref().map_err(|error| *error)?;
        if flows.len() != boundaries.len() {
            return Err(Issue::Missing);
        }
        let mut observations = Vec::with_capacity(self.points.len().saturating_sub(1));
        let mut start = 0;
        for pair in self.points.windows(2) {
            let period = InvestmentPeriod {
                period: Period::new(pair[0].effective, pair[1].effective)?,
                opening: exact(pair[0].value?, self.currency.scale)?,
                closing: exact(pair[1].value?, self.currency.scale)?,
            };
            let end = flows.partition_point(|flow| flow.time <= period.period.end);
            observations.push(ReturnObservation {
                period: period.period,
                value: period.time_weighted(&flows[start..end], &boundaries[start..end])?,
            });
            start = end;
        }
        ReturnSeries::new(self.currency.id, ReturnConvention::NetTotal, observations)
    }

    pub fn modified_dietz(&self) -> Analysis<f64> {
        self.period()?
            .modified_dietz(self.external_flows.as_ref().map_err(|error| *error)?)
    }

    /// Cash flow dates use an explicit reporting timezone.
    pub fn money_weighted(&self, reporting_timezone: chrono::FixedOffset) -> Analysis<YieldRoot> {
        let period = self.period()?;
        if period.opening < 0 || period.closing < 0 {
            return Err(Issue::Undefined);
        }
        let date = |time: DateTime<Utc>| time.with_timezone(&reporting_timezone).date_naive();
        let flows = self.external_flows.as_ref().map_err(|error| *error)?;
        let mut cash = Vec::with_capacity(flows.len() + 2);
        cash.push(DatedCash {
            date: date(period.period.start),
            amount: sub(0, period.opening)?,
        });
        for &flow in flows {
            cash.push(DatedCash {
                date: date(flow.time),
                amount: sub(0, flow.amount)?,
            });
        }
        cash.push(DatedCash {
            date: date(period.period.end),
            amount: period.closing,
        });
        xirr(&cash)
    }
}

impl PortfolioStore {
    pub async fn historical_valuation(
        &self,
        principal: Principal,
        request: HistoricalRequest<'_>,
    ) -> anyhow::Result<HistoricalValuation> {
        use anyhow::ensure;

        ensure!(
            request.evidence.len() <= request.scopes.len(),
            Issue::Unauthorized
        );
        let mut accounts = HashSet::new();
        let mut rows = 0_usize;
        let mut series = 0_usize;
        for input in request.evidence {
            rows = rows
                .saturating_add(input.marks.len())
                .saturating_add(input.fx.len());
            series = series.saturating_add(input.series.len());
            ensure!(
                request
                    .scopes
                    .iter()
                    .any(|scope| scope.account == input.account)
                    && accounts.insert((input.account.tenant, input.account.id)),
                Issue::Unauthorized
            );
        }
        ensure!(rows <= 100_000 && series <= 256, Issue::Limit);
        let books = self.analytical_journals(request.scopes, principal).await?;
        let mut inputs = Vec::with_capacity(books.len());
        for book in &books {
            let evidence = request
                .evidence
                .iter()
                .find(|entry| entry.account == book.revision.scope.account);
            if let Some(evidence) = evidence {
                authorize(evidence, request.operation).await?;
                inputs.push(EvidenceIndex::new(evidence.marks, evidence.fx)?);
            } else {
                inputs.push(EvidenceIndex::new(&[], &[])?);
            }
        }
        let answer = build_valuation(&books, &request, &inputs)?;
        // A computation does not grant a reusable publication entitlement.
        // Recheck the book and source grants after historical work.
        self.check_analytical_publication(&answer.revisions, principal)
            .await?;
        for evidence in request.evidence {
            authorize(evidence, request.operation).await?;
        }
        Ok(answer)
    }
}

async fn authorize(evidence: &HistoricalEvidence<'_>, operation: AnalyticalUse) -> Analysis<()> {
    if evidence.access.account() != evidence.account.id
        || evidence.series.len() > 256
        || evidence.marks.len().saturating_add(evidence.fx.len()) > 100_000
    {
        return Err(Issue::Unauthorized);
    }
    let mut seen = HashSet::new();
    for entry in evidence.series {
        if !seen.insert(entry.series) {
            return Err(Issue::Conflict);
        }
        let read = if entry.raw {
            GrantUse::QueryRaw
        } else {
            GrantUse::QueryDerived
        };
        for usage in [
            Some(read),
            Some(GrantUse::Derive),
            matches!(operation, AnalyticalUse::Display).then_some(GrantUse::Display),
        ]
        .into_iter()
        .flatten()
        {
            evidence
                .authorization
                .authorize(evidence.access, entry.series, usage)
                .await
                .map_err(|err| match err {
                    HistoryError::Denied => Issue::Unauthorized,
                    _ => Issue::Incomplete,
                })?;
        }
    }
    if evidence.marks.iter().any(|m| {
        !evidence.series.iter().any(|pin| {
            let series = pin.series;
            series.source == m.source
                && series.instrument == m.instrument
                && series.listing == m.listing
                && series.specification == m.specification
        })
    }) || evidence.fx.iter().any(|fx| {
        !evidence
            .series
            .iter()
            .any(|pin| pin.series.source == fx.source && pin.fx_pair == Some((fx.from, fx.to)))
    }) {
        return Err(Issue::Unauthorized);
    }
    Ok(())
}

type MarkKey = (Uuid, Option<Uuid>, Uuid);

struct EvidenceIndex {
    marks: HashMap<MarkKey, Vec<Mark>>,
    fx: HashMap<(Uuid, Uuid), Vec<FxMark>>,
}

fn select<T: Copy + PartialEq>(
    entries: Option<&Vec<T>>,
    at: DateTime<Utc>,
    known: DateTime<Utc>,
    clocks: impl Fn(T) -> (DateTime<Utc>, DateTime<Utc>, DateTime<Utc>, u32),
) -> Analysis<T> {
    let entries = entries.ok_or(Issue::Missing)?;
    let end = entries.partition_point(|&entry| clocks(entry).0 <= at);
    let mut selected = entries[..end]
        .iter()
        .rev()
        .copied()
        .filter(|&entry| clocks(entry).1 <= known);
    let entry = selected.next().ok_or(Issue::Missing)?;
    let (effective, recorded, fresh, revision) = clocks(entry);
    if selected.next().is_some_and(|other| {
        let (e, r, _, v) = clocks(other);
        (e, r, v) == (effective, recorded, revision) && other != entry
    }) {
        return Err(Issue::Conflict);
    }
    if at > fresh {
        Err(Issue::Stale)
    } else {
        Ok(entry)
    }
}

fn mark_clocks(mark: Mark) -> (DateTime<Utc>, DateTime<Utc>, DateTime<Utc>, u32) {
    (
        mark.effective_at,
        mark.recorded_at,
        mark.fresh_until,
        mark.revision,
    )
}

fn fx_clocks(mark: FxMark) -> (DateTime<Utc>, DateTime<Utc>, DateTime<Utc>, u32) {
    (
        mark.effective_at,
        mark.recorded_at,
        mark.fresh_until,
        mark.revision,
    )
}

impl EvidenceIndex {
    fn new(marks: &[Mark], fx: &[FxMark]) -> Analysis<Self> {
        let mut index = Self {
            marks: HashMap::new(),
            fx: HashMap::new(),
        };
        for &mark in marks {
            if mark.fresh_until < mark.effective_at
                || mark.recorded_at < mark.effective_at
                || mark.price.scale > 18
            {
                return Err(Issue::Invalid);
            }
            index
                .marks
                .entry((mark.instrument, mark.listing, mark.specification))
                .or_default()
                .push(mark);
        }
        for &mark in fx {
            if mark.fresh_until < mark.effective_at
                || mark.recorded_at < mark.effective_at
                || mark.rate.coefficient <= 0
                || mark.rate.scale > 18
                || mark.from == mark.to
            {
                return Err(Issue::Invalid);
            }
            index.fx.entry((mark.from, mark.to)).or_default().push(mark);
        }
        for list in index.marks.values_mut() {
            if list.iter().any(|x| x.source != list[0].source) {
                return Err(Issue::Conflict);
            }
            list.sort_unstable_by_key(|x| (x.effective_at, x.recorded_at, x.revision));
        }
        for list in index.fx.values_mut() {
            if list.iter().any(|x| x.source != list[0].source) {
                return Err(Issue::Conflict);
            }
            list.sort_unstable_by_key(|x| (x.effective_at, x.recorded_at, x.revision));
        }
        Ok(index)
    }

    fn fx(
        &self,
        from: Uuid,
        to: Uuid,
        at: DateTime<Utc>,
        known: DateTime<Utc>,
    ) -> Analysis<FxMark> {
        select(self.fx.get(&(from, to)), at, known, fx_clocks)
    }
}

struct Timeline<'a> {
    book: &'a CapturedJournal,
    current: Accounting,
    active: Vec<(Uuid, &'a Event)>,
    cursor: usize,
    seen: usize,
    sorted_recorded: bool,
}

impl<'a> Timeline<'a> {
    fn new(book: &'a CapturedJournal) -> Self {
        Self {
            book,
            current: Accounting::new(book.policy),
            active: Vec::new(),
            cursor: 0,
            seen: usize::MAX,
            sorted_recorded: book
                .entries
                .windows(2)
                .all(|pair| pair[0].recorded_at <= pair[1].recorded_at),
        }
    }

    fn advance(
        &mut self,
        at: DateTime<Utc>,
        known: DateTime<Utc>,
        work: &mut usize,
    ) -> Analysis<()> {
        if !self.sorted_recorded {
            return Err(Issue::Invalid);
        }
        let seen = self
            .book
            .entries
            .partition_point(|entry| entry.recorded_at <= known);
        if seen != self.seen {
            let only_forward = self.seen != usize::MAX
                && self.book.entries[self.seen..seen].iter().all(|entry| {
                    entry.event.action.previous().is_none()
                        && self.active.last().is_none_or(|(root, prior)| {
                            entry.event.order(entry.event.id) > prior.order(*root)
                        })
                });
            if only_forward {
                let tail = self.active.len();
                self.active.extend(
                    self.book.entries[self.seen..seen]
                        .iter()
                        .map(|entry| (entry.event.id, &entry.event)),
                );
                self.active[tail..].sort_unstable_by_key(|(root, event)| event.order(*root));
            } else {
                *work = work.checked_add(seen).ok_or(Issue::Limit)?;
                if *work > 5_000_000 {
                    return Err(Issue::Limit);
                }
                self.active = active_events(
                    self.book.entries[..seen]
                        .iter()
                        .map(|entry| (&entry.event, entry.recorded_at)),
                    DateTime::<Utc>::MAX_UTC,
                    known,
                )?;
                self.current = Accounting::new(self.book.policy);
                self.cursor = 0;
            }
            self.seen = seen;
        }
        while let Some((_, event)) = self
            .active
            .get(self.cursor)
            .filter(|(_, event)| event.effective_at <= at)
        {
            self.current.apply(event)?;
            self.cursor += 1;
        }
        Ok(())
    }
}

fn build_valuation(
    books: &[CapturedJournal],
    request: &HistoricalRequest<'_>,
    inputs: &[EvidenceIndex],
) -> Analysis<HistoricalValuation> {
    request.currency.validate()?;
    if request.cuts.len() > MAX_SAMPLES {
        return Err(Issue::Limit);
    }
    if request.cuts.is_empty()
        || request.cuts.windows(2).any(|pair| pair[0] >= pair[1])
        || request.cuts.iter().any(|&at| request.knowledge.at(at) < at)
    {
        return Err(Issue::Invalid);
    }
    let last = *request.cuts.last().ok_or(Issue::Insufficient)?;
    let mut identities = HashSet::new();
    let known = request.knowledge.at(last);
    for entry in books
        .iter()
        .flat_map(|book| &book.entries)
        .filter(|entry| entry.recorded_at <= known && entry.event.effective_at <= last)
    {
        if !identities.insert((
            entry.event.provenance.source,
            entry.event.provenance.external_id.as_str(),
        )) {
            return Err(Issue::Conflict);
        }
    }
    let mut timelines: Vec<_> = books.iter().map(Timeline::new).collect();
    let mut points = Vec::with_capacity(request.cuts.len());
    let mut final_accounts = Vec::new();
    let mut work = 0;
    for &at in request.cuts {
        let known = request.knowledge.at(at);
        for timeline in &mut timelines {
            timeline.advance(at, known, &mut work)?;
        }
        let valuation_rows = timelines
            .iter()
            .map(|timeline| timeline.current.positions.len() + timeline.current.cash.len())
            .sum::<usize>();
        if valuation_rows.saturating_mul(request.cuts.len()) > 50_000_000 {
            return Err(Issue::Limit);
        }
        let mut total = Ok(0_i128);
        for (timeline, input) in timelines.iter().zip(inputs) {
            let (value, details) =
                snapshot(timeline, input, request.currency, at, known, at == last)?;
            total = total.and_then(|prior| Ok(sum(prior, value?)?));
            final_accounts.extend(details);
        }
        points.push(ValuationPoint {
            effective: at,
            known,
            value: total.map(|x| Decimal::new(x, request.currency.scale)),
            provisional: request.cuts.len() == 1 || total.is_err(),
        });
    }
    let external_flows = flows(
        &timelines,
        inputs,
        request.cuts[0],
        last,
        request.knowledge,
        request.currency,
    );
    Ok(HistoricalValuation {
        revisions: books.iter().map(|book| book.revision.clone()).collect(),
        knowledge: request.knowledge,
        currency: request.currency,
        points,
        final_accounts,
        external_flows,
    })
}

fn snapshot(
    timeline: &Timeline<'_>,
    input: &EvidenceIndex,
    currency: ReportingCurrency,
    at: DateTime<Utc>,
    known: DateTime<Utc>,
    details: bool,
) -> Analysis<(Analysis<i128>, Option<AccountValuation>)> {
    let state = &timeline.current;
    let mut valuation = ValuationBook::new(state, currency.id, currency.scale)?;
    let mut positions = BTreeMap::new();
    let mut conversion = BTreeMap::new();
    let mut issue = None;
    let mut currency_ids = HashSet::new();
    for (&key, position) in &state.positions {
        if position.units == 0
            && !(position.terms.asset == Asset::Future && position.unsettled != 0)
        {
            continue;
        }
        currency_ids.insert(position.terms.currency);
        let marks = input
            .marks
            .get(&(key.instrument, key.listing, position.terms.specification));
        match select(marks, at, known, mark_clocks) {
            Ok(mark) => {
                valuation.mark(key, mark, at, known)?;
                if details {
                    positions.insert(key, (mark, value_position(key, position, mark)?));
                }
            }
            Err(error) => {
                issue.get_or_insert(error);
            }
        }
    }
    currency_ids.extend(
        state
            .cash
            .iter()
            .filter(|(_, cash)| cash.balance != 0)
            .map(|(&id, _)| id),
    );
    for id in currency_ids {
        if id != currency.id {
            match input.fx(id, currency.id, at, known) {
                Ok(mark) => {
                    valuation.fx(mark, at, known)?;
                    if details {
                        conversion.insert(id, mark);
                    }
                }
                Err(error) => {
                    issue.get_or_insert(error);
                }
            }
        }
    }
    let value = match (issue, valuation.total(at, known)?) {
        (Some(error), _) => Err(error),
        (None, super::super::Availability::Available(value)) => Ok(exact(value, currency.scale)?),
        (None, super::super::Availability::Missing) => Err(Issue::Missing),
        (None, super::super::Availability::Stale) => Err(Issue::Stale),
        (None, super::super::Availability::Incomplete) => Err(Issue::Incomplete),
    };
    Ok((
        value,
        details.then(|| AccountValuation {
            scope: timeline.book.revision.scope,
            accounting: state.clone(),
            positions,
            conversion,
        }),
    ))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Transfer {
    book: Uuid,
    at: DateTime<Utc>,
    instrument: Option<PositionKey>,
    denomination: Uuid,
    amount: i128,
    scale: u8,
}

fn flows(
    timelines: &[Timeline<'_>],
    inputs: &[EvidenceIndex],
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    policy: Knowledge,
    currency: ReportingCurrency,
) -> Analysis<Vec<ExternalFlow>> {
    let mut cash = BTreeMap::<DateTime<Utc>, i128>::new();
    let mut transfers = HashMap::<Uuid, Transfer>::new();
    let mut matched = HashSet::new();
    for (timeline, input) in timelines.iter().zip(inputs) {
        for event in timeline.active[..timeline.cursor]
            .iter()
            .map(|(_, event)| *event)
            .filter(|event| start < event.effective_at && event.effective_at <= end)
        {
            let at = event.effective_at;
            let fact = event.action.fact().ok_or(Issue::Invalid)?;
            let mut transfer = None;
            match fact {
                Fact::Cash {
                    currency: from,
                    amount,
                    scale,
                    category,
                    movement,
                } => {
                    if matches!(
                        category,
                        CashKind::Opening | CashKind::Deposit | CashKind::Withdrawal
                    ) {
                        let converted = if *from == currency.id {
                            exact(*amount, currency.scale)?
                        } else {
                            product(
                                &[
                                    *amount,
                                    input.fx(*from, currency.id, at, policy.at(at))?.rate,
                                ],
                                currency.scale,
                            )?
                        };
                        let prior = cash.entry(at).or_default();
                        *prior = sum(*prior, converted)?;
                    } else if *category == CashKind::Transfer {
                        transfer = Some((
                            movement.ok_or(Issue::Incomplete)?,
                            None,
                            *from,
                            exact(*amount, *scale)?,
                            *scale,
                        ));
                    }
                }
                Fact::TransferIn {
                    key,
                    terms,
                    quantity,
                    movement,
                    ..
                }
                | Fact::TransferOut {
                    key,
                    terms,
                    quantity,
                    movement,
                    ..
                } => {
                    let units = exact(*quantity, terms.quantity_scale)?;
                    let units = if matches!(fact, Fact::TransferIn { .. }) {
                        units
                    } else {
                        sub(0, units)?
                    };
                    transfer = Some((
                        *movement,
                        Some(*key),
                        terms.currency,
                        units,
                        terms.quantity_scale,
                    ));
                }
                Fact::Opening { .. } => return Err(Issue::Incomplete),
                _ => {}
            }
            if let Some((id, instrument, denomination, amount, scale)) = transfer {
                if matched.contains(&id) {
                    return Err(Issue::Conflict);
                }
                let transfer = Transfer {
                    book: timeline.book.revision.scope.portfolio,
                    at,
                    instrument,
                    denomination,
                    amount,
                    scale,
                };
                if let Some(other) = transfers.remove(&id) {
                    if other.book == transfer.book
                        || other.at != at
                        || other.instrument != instrument
                        || other.denomination != denomination
                        || other.scale != scale
                        || sum(other.amount, amount)? != 0
                    {
                        return Err(Issue::Conflict);
                    }
                    matched.insert(id);
                } else {
                    transfers.insert(id, transfer);
                }
            }
        }
    }
    if !transfers.is_empty() {
        return Err(Issue::Incomplete);
    }
    Ok(cash
        .into_iter()
        .filter(|&(_, amount)| amount != 0)
        .map(|(time, amount)| ExternalFlow { time, amount })
        .collect())
}
