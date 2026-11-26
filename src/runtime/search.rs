use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    mem::size_of,
    sync::Arc,
};

use anyhow::{Result, ensure};
use uuid::Uuid;

use super::{
    AssetClass, Catalog, Instrument, Limits, Listing, MarketFilter,
    snapshot::{Alias, Classification, FundCode, TextPool},
};

const CANDIDATE_LIMIT: usize = 12_000;
const FUZZY_LIMIT: usize = 2_000;
const PAGE_LIMIT: usize = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SearchRank {
    ExactIdentifier,
    IdentifierPrefix,
    ExactName,
    NamePrefix,
    Fuzzy,
}

#[derive(Clone, Copy, Debug)]
pub struct SearchCursor {
    generation: Uuid,
    query: u64,
    rank: SearchRank,
    instrument: u32,
}

#[derive(Clone, Copy, Debug)]
pub struct SearchRequest<'a> {
    pub query: &'a str,
    pub market: MarketFilter,
    pub asset_class: Option<AssetClass>,
    pub limit: usize,
    pub after: Option<SearchCursor>,
}

#[derive(Debug)]
pub struct SearchHit<'a> {
    pub instrument: &'a Instrument,
    pub listing: Option<&'a Listing>,
    pub rank: SearchRank,
}

#[derive(Debug)]
pub struct SearchPage<'a> {
    pub hits: Vec<SearchHit<'a>>,
    pub next: Option<SearchCursor>,
    pub candidate_limit_reached: bool,
}

#[derive(PartialEq, Eq)]
struct Entry {
    term: Arc<str>,
    instrument: u32,
    listing: Option<u32>,
    identifier: bool,
    whole: bool,
}

#[derive(Default)]
pub(super) struct SearchIndex {
    entries: Vec<Entry>,
}

struct IndexBuild<'a> {
    entries: Vec<Entry>,
    text: &'a mut TextPool,
    limits: Limits,
}

impl SearchIndex {
    pub fn build(
        instruments: &[Instrument],
        aliases: &[Alias],
        funds: &[FundCode],
        classifications: &[Classification],
        text: &mut TextPool,
        limits: Limits,
    ) -> Result<Self> {
        let mut index = IndexBuild {
            entries: Vec::new(),
            text,
            limits,
        };
        for (slot, i) in instruments.iter().enumerate() {
            for name in [
                Some(&i.name),
                i.issuer.as_ref(),
                i.scheme.as_ref(),
                i.product.as_ref(),
                i.category.as_ref(),
            ]
            .into_iter()
            .flatten()
            {
                index.add(name, slot as u32, None, false)?;
            }
        }
        for class in classifications {
            index.add(&class.label, class.instrument, None, false)?;
            index.add(&class.code, class.instrument, None, false)?;
        }
        for a in aliases {
            index.add(&a.value, a.target.instrument, a.target.listing, true)?;
        }
        for f in funds {
            index.add(&f.code, f.instrument, None, true)?;
        }
        index.entries.sort_unstable_by(|a, b| {
            (&a.term, !a.identifier, !a.whole, a.instrument, a.listing).cmp(&(
                &b.term,
                !b.identifier,
                !b.whole,
                b.instrument,
                b.listing,
            ))
        });
        index.entries.dedup();
        index.entries.shrink_to_fit();
        Ok(Self {
            entries: index.entries,
        })
    }
    pub fn bytes(&self) -> usize {
        self.entries.capacity() * size_of::<Entry>()
    }

    fn prefix<'a>(&'a self, value: &'a str) -> impl Iterator<Item = &'a Entry> {
        let at = self.entries.partition_point(|e| e.term.as_ref() < value);
        self.entries[at..]
            .iter()
            .take_while(move |e| e.term.starts_with(value))
    }
}

impl IndexBuild<'_> {
    fn add(
        &mut self,
        name: &str,
        instrument: u32,
        listing: Option<u32>,
        identifier: bool,
    ) -> Result<()> {
        let normalized = normalize(name);
        if normalized.is_empty() {
            return Ok(());
        }
        self.term(&normalized, instrument, listing, identifier, true)?;
        if !identifier && normalized.contains(' ') {
            for word in normalized.split(' ').take(24) {
                self.term(word, instrument, listing, false, false)?;
            }
        }
        Ok(())
    }
    fn term(
        &mut self,
        value: &str,
        instrument: u32,
        listing: Option<u32>,
        identifier: bool,
        whole: bool,
    ) -> Result<()> {
        ensure!(
            self.entries.len() < self.limits.search_entries,
            "runtime search index budget exceeded"
        );
        let term = self.text.intern(value, self.limits.string_bytes)?;
        self.entries.push(Entry {
            term,
            instrument,
            listing,
            identifier,
            whole,
        });
        Ok(())
    }
}

fn normalize(text: &str) -> String {
    let mut normalized = String::with_capacity(text.len());
    for word in text.split_whitespace() {
        if !normalized.is_empty() {
            normalized.push(' ');
        }
        normalized.extend(word.chars().flat_map(char::to_lowercase));
    }
    normalized
}

fn one_edit(left: &str, right: &str) -> bool {
    let delta = left.chars().count() as isize - right.chars().count() as isize;
    if !(-1..=1).contains(&delta) {
        return false;
    }
    let mut a = left.chars().peekable();
    let mut b = right.chars().peekable();
    let mut edits = 0;
    while let (Some(x), Some(y)) = (a.peek(), b.peek()) {
        if x == y {
            a.next();
            b.next();
        } else {
            edits += 1;
            if edits > 1 {
                return false;
            }
            if delta >= 0 {
                a.next();
            }
            if delta <= 0 {
                b.next();
            }
        }
    }
    edits + usize::from(a.peek().is_some() || b.peek().is_some()) <= 1
}

impl Catalog {
    pub fn search<'a>(&'a self, request: SearchRequest<'_>) -> Result<SearchPage<'a>> {
        ensure!(
            (1..=128).contains(&request.query.len())
                && !request
                    .query
                    .chars()
                    .any(|c| c.is_control() && !c.is_whitespace()),
            "search query is empty or exceeds its bound"
        );
        ensure!(
            (1..=PAGE_LIMIT).contains(&request.limit),
            "search page limit must be 1 through 100"
        );
        let query = normalize(request.query);
        ensure!(!query.is_empty(), "search query is empty");
        let mut hasher = DefaultHasher::new();
        (&query, request.market, request.asset_class).hash(&mut hasher);
        let query_key = hasher.finish();
        if let Some(cursor) = request.after {
            ensure!(
                cursor.generation == self.generation() && cursor.query == query_key,
                "search cursor does not match the current generation and query"
            );
        }
        let mut best = HashMap::<u32, (SearchRank, Option<u32>)>::new();
        let consider =
            |best: &mut HashMap<u32, (SearchRank, Option<u32>)>, e: &Entry, rank: SearchRank| {
                let instrument = &self.instruments[e.instrument as usize];
                if request
                    .asset_class
                    .is_some_and(|class| class != instrument.asset_class)
                {
                    return;
                }
                let mut listing = e.listing;
                if request.market != MarketFilter::default() {
                    listing = match listing {
                        Some(slot) if request.market.matches(&self.listings[slot as usize]) => {
                            Some(slot)
                        }
                        Some(_) => return,
                        None => self
                            .listing_slots(e.instrument)
                            .find(|slot| request.market.matches(&self.listings[*slot as usize])),
                    };
                    if listing.is_none() {
                        return;
                    }
                }
                let preference = (rank, listing.is_none(), listing);
                best.entry(e.instrument)
                    .and_modify(|old| {
                        if preference < (old.0, old.1.is_none(), old.1) {
                            *old = (rank, listing);
                        }
                    })
                    .or_insert((rank, listing));
            };
        let mut truncated = false;
        // The fallback stays in a bounded leading-character region of the
        // dictionary. Fuzzy results remain suggestions only.
        for (at, e) in self.search.prefix(&query).enumerate() {
            if at == CANDIDATE_LIMIT {
                truncated = true;
                break;
            }
            let exact = e.term.as_ref() == query;
            let rank = match (e.identifier, exact && e.whole) {
                (true, true) => SearchRank::ExactIdentifier,
                (true, false) => SearchRank::IdentifierPrefix,
                (false, true) => SearchRank::ExactName,
                (false, false) => SearchRank::NamePrefix,
            };
            consider(&mut best, e, rank);
        }
        let mut matches = best.len();
        if matches == 0 && !query.contains(' ') && query.chars().count() >= 4 {
            let initial = &query[..query.chars().next().expect("nonempty query").len_utf8()];
            for (at, e) in self.search.prefix(initial).enumerate() {
                if at == FUZZY_LIMIT {
                    truncated = true;
                    break;
                }
                if !e.identifier && !e.term.starts_with(&query) && one_edit(&query, &e.term) {
                    consider(&mut best, e, SearchRank::Fuzzy);
                }
            }
            matches = best.len();
        }
        let mut ranked = Vec::with_capacity(matches.min(CANDIDATE_LIMIT + FUZZY_LIMIT));
        ranked.extend(
            best.into_iter()
                .map(|(i, (rank, listing))| (rank, i, listing))
                .filter(|&(rank, i, _)| {
                    request
                        .after
                        .is_none_or(|c| (rank, i) > (c.rank, c.instrument))
                }),
        );
        ranked.sort_unstable();
        let more = ranked.len() > request.limit;
        ranked.truncate(request.limit);
        let next = if more {
            ranked.last().map(|&(rank, instrument, _)| SearchCursor {
                generation: self.generation(),
                query: query_key,
                rank,
                instrument,
            })
        } else {
            None
        };
        let hits = ranked
            .into_iter()
            .map(|(rank, i, l)| SearchHit {
                rank,
                instrument: &self.instruments[i as usize],
                listing: l.map(|slot| &self.listings[slot as usize]),
            })
            .collect();
        Ok(SearchPage {
            hits,
            next,
            candidate_limit_reached: truncated,
        })
    }
}
