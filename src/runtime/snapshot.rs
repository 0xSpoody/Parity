use std::{
    collections::{HashMap, HashSet},
    mem::size_of,
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use uuid::Uuid;

use super::{load::Projection, search::SearchIndex, *};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Slots {
    pub instrument: u32,
    pub listing: Option<u32>,
}

#[derive(Debug)]
pub(super) struct Alias {
    pub namespace: Uuid,
    pub scope: Scope,
    pub value: Arc<str>,
    pub series: Option<Arc<str>>,
    pub target: Slots,
    pub effective: EffectiveRange,
}

#[derive(Debug)]
pub(super) struct FundCode {
    authority: Uuid,
    pub code: Arc<str>,
    variant: Arc<str>,
    pub instrument: u32,
}

#[derive(Debug)]
pub struct Classification {
    pub scheme: Uuid,
    pub code: Arc<str>,
    pub label: Arc<str>,
    pub(super) instrument: u32,
}

#[derive(Clone, Copy)]
struct Availability {
    capability: Uuid,
    target: Slots,
    status: AvailabilityStatus,
    effective: EffectiveRange,
}

#[derive(Clone, Copy)]
enum AvailabilityStatus {
    Available,
    Unavailable,
    Unknown,
}

#[derive(Debug, PartialEq, Eq)]
enum ScopeKind {
    Global,
    Venue,
    Segment,
}

#[derive(Debug, PartialEq, Eq)]
enum TargetKind {
    Security,
    Instrument,
    Listing,
}

struct Namespace {
    provider: Uuid,
    scope: ScopeKind,
    target: TargetKind,
    isin: bool,
    symbol: bool,
    series: bool,
}

pub struct Catalog {
    version: SnapshotVersion,
    generation: Uuid,
    pub(super) instruments: Vec<Instrument>,
    pub(super) listings: Vec<Listing>,
    listing_terms: Vec<ListingTerms>,
    derivatives: Vec<Derivative>,
    pub(super) aliases: Vec<Alias>,
    pub(super) funds: Vec<FundCode>,
    pub(super) classifications: Vec<Classification>,
    by_instrument: HashMap<Uuid, u32>,
    by_listing: HashMap<Uuid, u32>,
    listing_order: Vec<u32>,
    alias_order: Vec<u32>,
    symbols: Vec<u32>,
    chain: Vec<u32>,
    namespaces: HashMap<Uuid, Namespace>,
    isin_namespace: Option<Uuid>,
    routes: HashSet<ProviderRoute>,
    availability: Vec<Availability>,
    pub(super) search: SearchIndex,
    text_bytes: usize,
}

#[derive(Default)]
pub(super) struct TextPool {
    lookup: HashSet<Arc<str>>,
    bytes: usize,
}

impl TextPool {
    pub(super) fn intern(&mut self, value: &str, ceiling: usize) -> Result<Arc<str>> {
        ensure!(
            !value.is_empty() && value.len() <= 4096 && !value.chars().any(char::is_control),
            "invalid or oversized catalog string"
        );
        if let Some(existing) = self.lookup.get(value) {
            return Ok(existing.clone());
        }
        self.bytes += size_of::<usize>() * 2 + value.len();
        ensure!(self.bytes <= ceiling, "runtime string budget exceeded");
        let text: Arc<str> = Arc::from(value);
        self.lookup.insert(text.clone());
        Ok(text)
    }
    fn optional(&mut self, value: Option<String>, ceiling: usize) -> Result<Option<Arc<str>>> {
        value
            .as_deref()
            .map(|v| self.intern(v, ceiling))
            .transpose()
    }
}

fn key(alias: &Alias) -> (Uuid, Scope, &str, Option<&str>) {
    (
        alias.namespace,
        alias.scope,
        &alias.value,
        alias.series.as_deref(),
    )
}

impl Catalog {
    pub(super) fn build(
        version: SnapshotVersion,
        mut data: Projection,
        configured: &[ProviderRoute],
        limits: Limits,
    ) -> Result<Self> {
        ensure!(
            version.publication >= 0
                && version
                    .next_transition
                    .is_none_or(|t| t > version.effective_at),
            "invalid catalog version or time horizon"
        );
        let within_budget = data.instruments.len() <= limits.instruments as usize
            && data.listings.len() <= limits.listings as usize
            && [
                data.aliases.len(),
                data.funds.len(),
                data.classifications.len(),
                data.availability.len(),
            ]
            .into_iter()
            .all(|len| len <= limits.identifiers as usize);
        ensure!(within_budget, "catalog projection row budget exceeded");
        // UUID ordering gives deterministic tie breaks and stable test output.
        data.instruments.sort_unstable_by_key(|row| row.id);
        data.listings.sort_unstable_by_key(|row| row.id);
        let mut text = TextPool::default();
        let mut by_instrument = HashMap::with_capacity(data.instruments.len());
        let mut instruments = Vec::with_capacity(data.instruments.len());
        for row in data.instruments {
            let kind = Kind::parse(&row.kind)?;
            let index = instruments.len() as u32;
            ensure!(
                !row.id.is_nil() && by_instrument.insert(row.id, index).is_none(),
                "duplicate or nil canonical instrument"
            );
            instruments.push(Instrument {
                id: row.id,
                kind,
                asset_class: kind.asset_class().unwrap_or(AssetClass::Derivative),
                name: text.intern(&row.name, limits.string_bytes)?,
                issuer: text.optional(row.issuer, limits.string_bytes)?,
                scheme: text.optional(row.scheme, limits.string_bytes)?,
                product: text.optional(row.product, limits.string_bytes)?,
                category: text.optional(row.category, limits.string_bytes)?,
                derivative: None,
            });
        }
        let mut listings = Vec::with_capacity(data.listings.len());
        let mut listing_terms = Vec::new();
        let mut by_listing = HashMap::with_capacity(data.listings.len());
        for row in data.listings {
            let instrument = *by_instrument
                .get(&row.instrument)
                .context("listing has no canonical instrument")?;
            let index = listings.len() as u32;
            ensure!(
                !row.id.is_nil()
                    && !row.segment.is_nil()
                    && !row.venue.is_nil()
                    && by_listing.insert(row.id, index).is_none(),
                "invalid or duplicate canonical listing"
            );
            let terms = match (
                row.currency,
                row.tick,
                row.step,
                row.price_scale,
                row.quantity_scale,
            ) {
                (
                    Some(quote_currency_id),
                    Some(price_tick),
                    Some(quantity_step),
                    Some(price_scale),
                    Some(quantity_scale),
                ) => {
                    ensure!(
                        price_tick > 0 && quantity_step > 0,
                        "invalid listing precision"
                    );
                    let index = listing_terms.len() as u32;
                    listing_terms.push(ListingTerms {
                        quote_currency_id,
                        price_tick,
                        quantity_step,
                        price_scale,
                        quantity_scale,
                        settlement_convention_id: row.settlement_convention,
                    });
                    Some(index)
                }
                (None, None, None, None, None) => None,
                _ => anyhow::bail!("incomplete listing term record"),
            };
            listings.push(Listing {
                id: row.id,
                venue_id: row.venue,
                segment_id: row.segment,
                instrument,
                terms,
                status: ListingStatus::parse(row.status.as_deref())?,
            });
        }
        let target = |instrument: &Uuid, listing: Option<&Uuid>| -> Result<Slots> {
            let instrument = *by_instrument
                .get(instrument)
                .context("unresolved canonical instrument reference")?;
            let listing = listing
                .map(|id| {
                    by_listing
                        .get(id)
                        .copied()
                        .context("unresolved canonical listing reference")
                })
                .transpose()?;
            ensure!(
                listing.is_none_or(|slot| listings[slot as usize].instrument == instrument),
                "listing target ownership mismatch"
            );
            Ok(Slots {
                instrument,
                listing,
            })
        };
        let mut listing_order: Vec<_> = (0..listings.len() as u32).collect();
        listing_order.sort_unstable_by_key(|slot| listings[*slot as usize].instrument);
        let mut namespaces = HashMap::with_capacity(data.namespaces.len());
        let mut isin_namespace = None;
        for row in data.namespaces {
            let scope = match row.scope_kind.as_str() {
                "global" => ScopeKind::Global,
                "venue" => ScopeKind::Venue,
                "segment" => ScopeKind::Segment,
                _ => anyhow::bail!("invalid identifier scope kind"),
            };
            let target = match row.target_kind.as_str() {
                "security" => TargetKind::Security,
                "instrument" => TargetKind::Instrument,
                "listing" => TargetKind::Listing,
                _ => anyhow::bail!("invalid identifier target kind"),
            };
            let isin = row.standard == "isin";
            let series = row.standard == "symbol_series";
            ensure!(
                matches!(row.standard.as_str(), "isin" | "symbol_series" | "generic"),
                "invalid identifier standard"
            );
            if isin {
                ensure!(
                    scope == ScopeKind::Global
                        && target == TargetKind::Security
                        && isin_namespace.replace(row.id).is_none(),
                    "invalid or duplicate ISIN namespace"
                );
            }
            ensure!(
                namespaces
                    .insert(
                        row.id,
                        Namespace {
                            provider: row.provider,
                            scope,
                            target,
                            isin,
                            symbol: series || row.code == "contract-symbol",
                            series
                        }
                    )
                    .is_none(),
                "duplicate identifier namespace"
            );
        }
        let mut aliases = Vec::with_capacity(data.aliases.len());
        for row in data.aliases {
            let ns = namespaces
                .get(&row.namespace)
                .context("identifier namespace is missing")?;
            let resolved = target(&row.instrument, row.listing.as_ref())?;
            let scope = match (&ns.scope, row.venue, row.segment) {
                (ScopeKind::Global, None, None) => Scope::Global,
                (ScopeKind::Venue, Some(venue), None) => Scope::Venue(venue),
                (ScopeKind::Segment, Some(_), Some(segment)) => Scope::Segment(segment),
                _ => anyhow::bail!("identifier scope mismatch"),
            };
            ensure!(
                (ns.target == TargetKind::Listing) == resolved.listing.is_some()
                    && ns.series == row.series.is_some()
                    && (!ns.isin || crate::input::valid_isin(&row.value)),
                "identifier qualifier or target mismatch"
            );
            if let Some(slot) = resolved.listing {
                let listing = &listings[slot as usize];
                ensure!(
                    row.venue.is_none_or(|id| id == listing.venue_id)
                        && row.segment.is_none_or(|id| id == listing.segment_id),
                    "identifier and listing scopes disagree"
                );
            }
            let effective = range(row.lower, row.upper, version)?;
            aliases.push(Alias {
                namespace: row.namespace,
                scope,
                value: text.intern(&row.value, limits.string_bytes)?,
                series: text.optional(row.series, limits.string_bytes)?,
                target: resolved,
                effective,
            });
        }
        aliases.sort_unstable_by(|a, b| key(a).cmp(&key(b)));
        ensure!(
            !aliases.windows(2).any(|w| key(&w[0]) == key(&w[1])),
            "overlapping qualified identifier facts"
        );
        let mut alias_order: Vec<_> = (0..aliases.len() as u32).collect();
        alias_order.sort_unstable_by_key(|i| {
            let a = &aliases[*i as usize];
            (a.namespace, a.target)
        });
        let mut symbols = aliases
            .iter()
            .enumerate()
            .filter_map(|(i, a)| {
                (namespaces[&a.namespace].symbol && a.target.listing.is_some()).then_some(i as u32)
            })
            .collect::<Vec<_>>();
        symbols
            .sort_unstable_by(|a, b| aliases[*a as usize].value.cmp(&aliases[*b as usize].value));

        let mut funds = Vec::with_capacity(data.funds.len());
        for row in data.funds {
            let instrument = target(&row.instrument, None)?.instrument;
            ensure!(
                instruments[instrument as usize].kind == Kind::FundUnit,
                "fund code target is not a fund unit"
            );
            funds.push(FundCode {
                authority: row.authority,
                code: text.intern(&row.code, limits.string_bytes)?,
                variant: text.intern(&row.variant, limits.string_bytes)?,
                instrument,
            });
        }
        funds.sort_unstable_by(|a, b| {
            (&a.authority, &a.code, &a.variant).cmp(&(&b.authority, &b.code, &b.variant))
        });
        ensure!(
            !funds
                .windows(2)
                .any(|w| (&w[0].authority, &w[0].code, &w[0].variant)
                    == (&w[1].authority, &w[1].code, &w[1].variant)),
            "overlapping fund code facts"
        );
        let mut classifications = Vec::with_capacity(data.classifications.len());
        for row in data.classifications {
            classifications.push(Classification {
                instrument: target(&row.instrument, None)?.instrument,
                scheme: row.scheme,
                code: text.intern(&row.code, limits.string_bytes)?,
                label: text.intern(&row.label, limits.string_bytes)?,
            });
        }
        classifications.sort_unstable_by(|a, b| {
            (a.instrument, a.scheme, &a.code).cmp(&(b.instrument, b.scheme, &b.code))
        });
        let mut denomination_rows = HashMap::with_capacity(data.denominations.len());
        for row in data.denominations {
            ensure!(
                [
                    row.terms.quality_ref.as_deref(),
                    row.terms.settlement_ref.as_deref()
                ]
                .into_iter()
                .flatten()
                .all(|v| v.len() <= 4096),
                "oversized denomination reference"
            );
            ensure!(
                denomination_rows
                    .insert(row.contract_id, row.terms)
                    .is_none(),
                "overlapping denomination facts"
            );
        }
        let mut derivatives = Vec::with_capacity(data.contracts.len());
        for row in data.contracts {
            let linked = target(&row.instrument, Some(&row.listing))?;
            let listing = linked.listing.expect("typed derivative listing");
            let underlying = target(&row.underlying, None)?.instrument;
            let instrument = linked.instrument;
            let kind = instruments[instrument as usize].kind;
            let right = match row.right.as_deref() {
                None => None,
                Some("call") => Some(OptionRight::Call),
                Some("put") => Some(OptionRight::Put),
                _ => anyhow::bail!("invalid option right"),
            };
            ensure!(
                instrument != underlying
                    && matches!(kind, Kind::Future | Kind::Option)
                    && right.is_some() == (kind == Kind::Option)
                    && instruments[instrument as usize]
                        .derivative
                        .replace(derivatives.len() as u32)
                        .is_none(),
                "invalid derivative identity"
            );
            let specification = match (
                row.expiry,
                row.lot_size,
                row.multiplier,
                row.settlement_method,
            ) {
                (Some(expiry), Some(lot_size), Some(multiplier), Some(settlement_method)) => {
                    ensure!(
                        lot_size > 0
                            && multiplier > 0
                            && (kind == Kind::Option) == row.strike.is_some(),
                        "invalid derivative specification"
                    );
                    Some(Specification {
                        expiry,
                        lot_size,
                        multiplier,
                        settlement_method,
                        last_trade_at: row.last_trade_at,
                        strike: row.strike,
                        exercise_style: row.exercise_style,
                        quantity_freeze: row.quantity_freeze,
                        settlement_currency_id: row.settlement_currency,
                    })
                }
                (None, None, None, None) => None,
                _ => anyhow::bail!("partial derivative specification row"),
            };
            let denomination = denomination_rows.remove(&row.instrument).map(Box::new);
            let complete = specification.as_ref().is_some_and(|s| {
                s.last_trade_at.is_some()
                    && s.quantity_freeze.is_some()
                    && listings[listing as usize].terms.is_some()
                    && if row.requires_denomination {
                        denomination
                            .as_deref()
                            .is_some_and(|d| complete_market(s, d, kind))
                    } else {
                        s.settlement_method == "cash" && s.settlement_currency_id.is_some()
                    }
            });
            let expired =
                row.expired || listings[listing as usize].status == ListingStatus::Expired;
            derivatives.push(Derivative {
                right,
                expired,
                specification_complete: complete,
                specification,
                denomination,
                instrument,
                listing,
                underlying,
            });
        }
        ensure!(
            denomination_rows.is_empty(),
            "denomination has no matching contract"
        );
        for d in &derivatives {
            let mut root = d.underlying;
            if instruments[root as usize].kind == Kind::Future {
                ensure!(
                    instruments[d.instrument as usize].kind == Kind::Option,
                    "future may not reference another future"
                );
                root = derivatives[instruments[root as usize]
                    .derivative
                    .context("underlying future is missing")?
                    as usize]
                    .underlying;
            }
            instruments[d.instrument as usize].asset_class = instruments[root as usize]
                .kind
                .asset_class()
                .context("invalid derivative underlying chain")?;
        }
        ensure!(
            instruments
                .iter()
                .all(|i| matches!(i.kind, Kind::Future | Kind::Option) == i.derivative.is_some()),
            "derivative instrument has no matching identity"
        );
        let mut chain = derivatives
            .iter()
            .enumerate()
            .filter_map(|(i, d)| {
                (!d.expired
                    && d.specification.is_some()
                    && listings[d.listing as usize].status == ListingStatus::Active)
                    .then_some(i as u32)
            })
            .collect::<Vec<_>>();
        chain.sort_unstable_by(|i, j| {
            let select = |i: u32| {
                let d = &derivatives[i as usize];
                let s = d.specification.as_ref().expect("active terms");
                (
                    d.underlying,
                    s.expiry,
                    s.strike.as_ref(),
                    d.right,
                    d.instrument,
                )
            };
            select(*i).cmp(&select(*j))
        });
        let capabilities: HashMap<_, _> = data
            .capabilities
            .into_iter()
            .map(|c| (c.id, c.provider_id))
            .collect();
        let mut routes = HashSet::new();
        ensure!(configured.len() <= 256, "provider route budget exceeded");
        for route in configured {
            let ns = namespaces
                .get(&route.namespace)
                .context("unregistered provider namespace")?;
            ensure!(
                ns.provider == route.provider
                    && !ns.isin
                    && capabilities.get(&route.capability) == Some(&route.provider)
                    && routes.insert(*route),
                "invalid or duplicate provider mapping route"
            );
        }
        let mut availability = Vec::with_capacity(data.availability.len());
        for row in data.availability {
            ensure!(
                capabilities.contains_key(&row.capability),
                "missing provider capability"
            );
            let status = match row.status.as_str() {
                "available" => AvailabilityStatus::Available,
                "unavailable" => AvailabilityStatus::Unavailable,
                "unknown" => AvailabilityStatus::Unknown,
                _ => anyhow::bail!("invalid provider availability status"),
            };
            availability.push(Availability {
                capability: row.capability,
                target: target(&row.instrument, row.listing.as_ref())?,
                status,
                effective: range(row.lower, row.upper, version)?,
            });
        }
        availability.sort_unstable_by_key(|a| (a.capability, a.target));
        ensure!(
            !availability
                .windows(2)
                .any(|a| (a[0].capability, a[0].target) == (a[1].capability, a[1].target)),
            "overlapping provider availability"
        );
        let search = SearchIndex::build(
            &instruments,
            &aliases,
            &funds,
            &classifications,
            &mut text,
            limits,
        )?;
        Ok(Self {
            version,
            generation: Uuid::new_v4(),
            instruments,
            listings,
            listing_terms,
            derivatives,
            aliases,
            funds,
            classifications,
            by_instrument,
            by_listing,
            listing_order,
            alias_order,
            symbols,
            chain,
            namespaces,
            isin_namespace,
            routes,
            availability,
            search,
            text_bytes: text.bytes,
        })
    }

    pub fn version(&self) -> SnapshotVersion {
        self.version
    }
    pub fn generation(&self) -> Uuid {
        self.generation
    }
    pub fn instrument_count(&self) -> usize {
        self.instruments.len()
    }
    pub fn listing_count(&self) -> usize {
        self.listings.len()
    }
    pub fn identifier_count(&self) -> usize {
        self.aliases.len()
    }
    pub fn instrument(&self, id: Uuid) -> Option<&Instrument> {
        self.by_instrument
            .get(&id)
            .map(|s| &self.instruments[*s as usize])
    }
    pub fn listing(&self, id: Uuid) -> Option<&Listing> {
        self.by_listing
            .get(&id)
            .map(|s| &self.listings[*s as usize])
    }
    pub fn runtime_instrument_id(&self, id: Uuid) -> Option<RuntimeInstrumentId> {
        self.by_instrument
            .get(&id)
            .map(|&slot| RuntimeInstrumentId {
                generation: self.generation,
                slot,
            })
    }
    pub fn runtime_listing_id(&self, id: Uuid) -> Option<RuntimeListingId> {
        self.by_listing.get(&id).map(|&slot| RuntimeListingId {
            generation: self.generation,
            slot,
        })
    }
    pub fn instrument_by_runtime(&self, id: RuntimeInstrumentId) -> Option<&Instrument> {
        (id.generation == self.generation)
            .then(|| self.instruments.get(id.slot as usize))
            .flatten()
    }
    pub fn listing_by_runtime(&self, id: RuntimeListingId) -> Option<&Listing> {
        (id.generation == self.generation)
            .then(|| self.listings.get(id.slot as usize))
            .flatten()
    }
    pub fn listing_instrument(&self, listing: Uuid) -> Option<&Instrument> {
        self.listing(listing)
            .map(|l| &self.instruments[l.instrument as usize])
    }
    pub fn listing_terms(&self, listing: Uuid) -> Option<&ListingTerms> {
        self.listing(listing)?
            .terms
            .map(|i| &self.listing_terms[i as usize])
    }
    pub(super) fn listing_slots(&self, instrument: u32) -> impl Iterator<Item = u32> + '_ {
        let start = self
            .listing_order
            .partition_point(|i| self.listings[*i as usize].instrument < instrument);
        self.listing_order[start..]
            .iter()
            .copied()
            .take_while(move |i| self.listings[*i as usize].instrument == instrument)
    }
    pub fn instrument_listings(&self, id: Uuid) -> impl Iterator<Item = &Listing> {
        self.by_instrument
            .get(&id)
            .into_iter()
            .flat_map(|slot| self.listing_slots(*slot))
            .map(|i| &self.listings[i as usize])
    }
    pub fn classifications(&self, id: Uuid) -> impl Iterator<Item = &Classification> {
        let slot = self.by_instrument.get(&id).copied().unwrap_or(u32::MAX);
        let start = self
            .classifications
            .partition_point(|c| c.instrument < slot);
        self.classifications[start..]
            .iter()
            .take_while(move |c| c.instrument == slot)
    }
    pub fn contract(&self, id: Uuid) -> Option<&Derivative> {
        self.instrument(id)?
            .derivative
            .map(|d| &self.derivatives[d as usize])
    }
    pub fn derivative_target(&self, id: Uuid) -> Option<Target<'_>> {
        self.contract(id).map(|d| {
            self.target(Slots {
                instrument: d.instrument,
                listing: Some(d.listing),
            })
        })
    }
    pub fn underlying(&self, id: Uuid) -> Option<&Instrument> {
        self.contract(id)
            .map(|d| &self.instruments[d.underlying as usize])
    }
    pub fn readiness(&self, listing: Uuid) -> Option<Readiness> {
        let l = self.listing(listing)?;
        let spec = self.instruments[l.instrument as usize]
            .derivative
            .map(|i| &self.derivatives[i as usize]);
        Some(Readiness {
            identity_present: true,
            specification_complete: spec.map_or(l.terms.is_some(), |s| s.specification_complete),
            listing_status: l.status,
            expired: l.status == ListingStatus::Expired || spec.is_some_and(|s| s.expired),
            authorization: Authorization::Unchecked,
        })
    }

    pub fn chain<'a>(
        &'a self,
        underlying: Uuid,
        filter: ChainFilter<'a>,
        limit: usize,
    ) -> impl Iterator<Item = (&'a Instrument, &'a Derivative)> + 'a {
        self.filtered_chain(underlying, filter)
            .take(limit.min(4096))
            .map(|d| (&self.instruments[d.instrument as usize], d))
    }

    pub fn expiries<'a>(
        &'a self,
        underlying: Uuid,
        filter: ChainFilter<'a>,
        limit: usize,
    ) -> impl Iterator<Item = NaiveDate> + 'a {
        let mut previous = None;
        self.filtered_chain(underlying, filter)
            .map(|d| d.specification.as_ref().expect("current expiry").expiry)
            .filter(move |expiry| previous.replace(*expiry) != Some(*expiry))
            .take(limit.min(4096))
    }

    pub fn strikes<'a>(
        &'a self,
        underlying: Uuid,
        expiry: NaiveDate,
        mut filter: ChainFilter<'a>,
        limit: usize,
    ) -> impl Iterator<Item = &'a sqlx::types::BigDecimal> + 'a {
        filter.expiry = Some(expiry);
        let mut previous = None;
        self.filtered_chain(underlying, filter)
            .filter_map(|d| d.specification.as_ref().and_then(|s| s.strike.as_ref()))
            .filter(move |strike| previous.replace(*strike) != Some(*strike))
            .take(limit.min(4096))
    }

    fn filtered_chain<'a>(
        &'a self,
        underlying: Uuid,
        filter: ChainFilter<'a>,
    ) -> impl Iterator<Item = &'a Derivative> + 'a {
        let slot = self
            .by_instrument
            .get(&underlying)
            .copied()
            .unwrap_or(u32::MAX);
        let sort_key = move |i: &u32| {
            let d = &self.derivatives[*i as usize];
            (
                d.underlying,
                d.specification
                    .as_ref()
                    .expect("indexed operative specification")
                    .expiry,
            )
        };
        let from = self
            .chain
            .partition_point(|i| sort_key(i) < (slot, filter.expiry.unwrap_or(NaiveDate::MIN)));
        let through = self
            .chain
            .partition_point(|i| sort_key(i) <= (slot, filter.expiry.unwrap_or(NaiveDate::MAX)));
        self.chain[from..through]
            .iter()
            .map(|i| &self.derivatives[*i as usize])
            .filter(move |d| {
                filter.right.is_none_or(|r| d.right == Some(r))
                    && filter
                        .kind
                        .is_none_or(|k| self.instruments[d.instrument as usize].kind == k)
                    && filter.strike.is_none_or(|strike| {
                        d.specification.as_ref().and_then(|s| s.strike.as_ref()) == Some(strike)
                    })
                    && filter.market.matches(&self.listings[d.listing as usize])
            })
    }

    fn target(&self, s: Slots) -> Target<'_> {
        Target {
            instrument: &self.instruments[s.instrument as usize],
            listing: s.listing.map(|l| &self.listings[l as usize]),
        }
    }
    fn target_resolution(&self, slots: Slots) -> Resolution<Target<'_>> {
        let target = self.target(slots);
        if target
            .listing
            .is_some_and(|l| l.status == ListingStatus::Expired)
            || target
                .instrument
                .derivative
                .is_some_and(|d| self.derivatives[d as usize].expired)
        {
            Resolution::Expired
        } else {
            Resolution::Found(target)
        }
    }
    fn alias_matches<'a, 'q>(
        &'a self,
        namespace: Uuid,
        scope: Scope,
        value: &'q str,
        series: Option<&'q str>,
    ) -> impl Iterator<Item = &'a Alias> + use<'a, 'q> {
        let start = self.aliases.partition_point(|a| {
            (a.namespace, a.scope, a.value.as_ref()) < (namespace, scope, value)
        });
        self.aliases[start..]
            .iter()
            .take_while(move |a| {
                (a.namespace, a.scope, a.value.as_ref()) == (namespace, scope, value)
            })
            .filter(move |a| series.is_none_or(|s| a.series.as_deref() == Some(s)))
    }
    pub fn identifier(
        &self,
        namespace: Uuid,
        scope: Scope,
        value: &str,
        series: Option<&str>,
    ) -> Resolution<Target<'_>> {
        let mut candidates = self.alias_matches(namespace, scope, value, series);
        match (candidates.next(), candidates.next()) {
            (Some(a), None) => self.target_resolution(a.target),
            (Some(_), Some(_)) => Resolution::Ambiguous,
            _ => Resolution::NotFound,
        }
    }
    pub fn isin(&self, value: &str) -> Resolution<Target<'_>> {
        self.isin_namespace.map_or(Resolution::NotFound, |ns| {
            self.identifier(ns, Scope::Global, value, None)
        })
    }
    pub fn symbol(
        &self,
        value: &str,
        series: Option<&str>,
        filter: MarketFilter,
    ) -> Resolution<Target<'_>> {
        let start = self
            .symbols
            .partition_point(|i| self.aliases[*i as usize].value.as_ref() < value);
        let candidates = self.symbols[start..]
            .iter()
            .map(|i| &self.aliases[*i as usize])
            .take_while(|a| a.value.as_ref() == value)
            .filter(|a| series.is_none_or(|series| a.series.as_deref() == Some(series)))
            .map(|a| a.target)
            .filter(|target| {
                target
                    .listing
                    .is_some_and(|i| filter.matches(&self.listings[i as usize]))
            });
        let mut selected = None;
        for target in candidates {
            if selected.is_some_and(|current| current != target) {
                return Resolution::Ambiguous;
            }
            selected = Some(target);
        }
        selected.map_or(Resolution::NotFound, |target| {
            self.target_resolution(target)
        })
    }
    pub fn fund_code(
        &self,
        authority: Uuid,
        code: &str,
        variant: Option<&str>,
    ) -> Resolution<&Instrument> {
        let start = self
            .funds
            .partition_point(|a| (a.authority, a.code.as_ref()) < (authority, code));
        let mut selected = None;
        for row in self.funds[start..]
            .iter()
            .take_while(|a| (a.authority, a.code.as_ref()) == (authority, code))
            .filter(|a| variant.is_none_or(|v| a.variant.as_ref() == v))
        {
            if selected.is_some_and(|current| current != row.instrument) {
                return Resolution::Ambiguous;
            }
            selected = Some(row.instrument);
        }
        selected.map_or(Resolution::NotFound, |i| {
            Resolution::Found(&self.instruments[i as usize])
        })
    }

    pub fn provider_identifier(
        &self,
        route: ProviderRoute,
        scope: Scope,
        value: &str,
        series: Option<&str>,
    ) -> Resolution<ProviderMatch<'_>> {
        if !self.routes.contains(&route) {
            return Resolution::Unsupported;
        }
        let mut matches = self.alias_matches(route.namespace, scope, value, series);
        match (matches.next(), matches.next()) {
            (Some(a), None) => self.provider_match(route, a),
            (Some(_), Some(_)) => Resolution::Ambiguous,
            _ => Resolution::NotFound,
        }
    }
    pub fn provider_mapping(
        &self,
        route: ProviderRoute,
        instrument: Uuid,
        listing: Option<Uuid>,
        scope: Scope,
    ) -> Resolution<ProviderMatch<'_>> {
        if !self.routes.contains(&route) {
            return Resolution::Unsupported;
        }
        let Some(&instrument) = self.by_instrument.get(&instrument) else {
            return Resolution::NotFound;
        };
        let listing = match listing {
            Some(id) => match self.by_listing.get(&id) {
                Some(&index) if self.listings[index as usize].instrument == instrument => {
                    Some(index)
                }
                _ => return Resolution::NotFound,
            },
            None => None,
        };
        let target = Slots {
            instrument,
            listing,
        };
        let start = self.alias_order.partition_point(|i| {
            let a = &self.aliases[*i as usize];
            (a.namespace, a.target) < (route.namespace, target)
        });
        let mut candidates = self.alias_order[start..]
            .iter()
            .map(|i| &self.aliases[*i as usize])
            .take_while(|a| (a.namespace, a.target) == (route.namespace, target))
            .filter(|a| a.scope == scope);
        match (candidates.next(), candidates.next()) {
            (Some(a), None) => self.provider_match(route, a),
            (Some(_), Some(_)) => Resolution::Ambiguous,
            _ => Resolution::Unresolved,
        }
    }
    fn provider_match<'a>(
        &'a self,
        route: ProviderRoute,
        alias: &'a Alias,
    ) -> Resolution<ProviderMatch<'a>> {
        let Resolution::Found(target) = self.target_resolution(alias.target) else {
            return Resolution::Expired;
        };
        let key = (route.capability, alias.target);
        let Ok(position) = self
            .availability
            .binary_search_by_key(&key, |a| (a.capability, a.target))
        else {
            return Resolution::Unresolved;
        };
        let a = self.availability[position];
        match a.status {
            AvailabilityStatus::Available => Resolution::Found(ProviderMatch {
                target,
                value: &alias.value,
                series: alias.series.as_deref(),
                scope: alias.scope,
                effective: EffectiveRange {
                    from: alias.effective.from.max(a.effective.from),
                    until: match (alias.effective.until, a.effective.until) {
                        (Some(x), Some(y)) => Some(x.min(y)),
                        (x, y) => x.or(y),
                    },
                },
            }),
            AvailabilityStatus::Unavailable => Resolution::Unsupported,
            AvailabilityStatus::Unknown => Resolution::Unresolved,
        }
    }
    pub fn footprint(&self) -> Footprint {
        Footprint {
            instrument_record_bytes: size_of::<Instrument>(),
            listing_record_bytes: size_of::<Listing>(),
            instrument_and_listing_bytes: self.instruments.capacity() * size_of::<Instrument>()
                + self.listings.capacity() * size_of::<Listing>(),
            identifier_bytes: self.aliases.capacity() * size_of::<Alias>()
                + self.funds.capacity() * size_of::<FundCode>(),
            string_bytes: self.text_bytes,
            lookup_index_bytes: (self.by_instrument.capacity() + self.by_listing.capacity())
                * (size_of::<(Uuid, u32)>() + 1)
                + (self.listing_order.capacity()
                    + self.alias_order.capacity()
                    + self.symbols.capacity())
                    * size_of::<u32>(),
            search_index_bytes: self.search.bytes(),
            derivative_chain_bytes: self.chain.capacity() * size_of::<u32>(),
            derivative_record_bytes: self.derivatives.capacity() * size_of::<Derivative>()
                + self
                    .derivatives
                    .iter()
                    .filter(|d| d.denomination.is_some())
                    .count()
                    * size_of::<Denomination>(),
            other_reference_bytes: self.listing_terms.capacity() * size_of::<ListingTerms>()
                + self.classifications.capacity() * size_of::<Classification>()
                + self.availability.capacity() * size_of::<Availability>()
                + self.namespaces.capacity() * (size_of::<(Uuid, Namespace)>() + 1)
                + self.routes.capacity() * (size_of::<ProviderRoute>() + 1),
        }
    }
}

impl MarketFilter {
    pub(super) fn matches(self, l: &Listing) -> bool {
        self.venue.is_none_or(|v| v == l.venue_id) && self.segment.is_none_or(|s| s == l.segment_id)
    }
}

fn range(
    from: Option<chrono::DateTime<chrono::Utc>>,
    until: Option<chrono::DateTime<chrono::Utc>>,
    version: SnapshotVersion,
) -> Result<EffectiveRange> {
    ensure!(
        from.is_none_or(|from| from <= version.effective_at)
            && until.is_none_or(|until| until > version.effective_at),
        "out-of-snapshot effective identifier or availability"
    );
    Ok(EffectiveRange { from, until })
}

fn complete_market(s: &Specification, d: &Denomination, kind: Kind) -> bool {
    d.settlement_ref.is_some()
        && (kind != Kind::Option || d.exercise_outcome.is_some())
        && match s.settlement_method.as_str() {
            "cash" => s.settlement_currency_id.is_some(),
            "physical" => {
                d.delivery_unit.is_some()
                    && d.delivery_quantity.is_some()
                    && d.delivery_grade.is_some()
                    && d.delivery_location.is_some()
                    && d.quality_ref.is_some()
                    && d.delivery_from.is_some()
                    && d.delivery_through.is_some()
            }
            _ => d.exercise_outcome.as_deref() == Some("future_position"),
        }
}
