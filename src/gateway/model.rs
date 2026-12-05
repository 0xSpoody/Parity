use anyhow::{Result, ensure};
use bytes::Bytes;
use chrono::{DateTime, Datelike, Utc};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;

use crate::{
    analytics::{
        Candle, Gap, GapKind, Method, Notice, Phase, SeriesKey, SessionKind, TimeQuality, Timeframe,
    },
    market_data::{
        Binding, BookView, Change, DepthKind, Event, Freshness, Level, Observation, Quote, Side,
        Source, Times, TradingStatus,
    },
    runtime::{Catalog, CatalogStore, ListingStatus},
};

use super::wire::{self, record::Data};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Field {
    Quote,
    Depth,
    Statistics,
    Candles(Timeframe),
    Trades,
}

impl Field {
    fn wire(self) -> (u32, u32) {
        match self {
            Self::Quote => (1, 0),
            Self::Depth => (2, 0),
            Self::Statistics => (3, 0),
            Self::Candles(Timeframe::Yearly) => (4, 16),
            Self::Candles(frame) => (
                4,
                Timeframe::STANDARD
                    .iter()
                    .position(|&f| f == frame)
                    .map_or(0, |i| i as u32 + 1),
            ),
            Self::Trades => (5, 0),
        }
    }

    fn parse(field: u32, frame: u32) -> Option<Self> {
        match (field, frame) {
            (1, 0) => Some(Self::Quote),
            (2, 0) => Some(Self::Depth),
            (3, 0) => Some(Self::Statistics),
            (4, 1..=15) => Some(Self::Candles(Timeframe::STANDARD[(frame - 1) as usize])),
            (4, 16) => Some(Self::Candles(Timeframe::Yearly)),
            (5, 0) => Some(Self::Trades),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub source: Source,
    pub field: Field,
}

impl Key {
    pub fn new(binding: Binding, field: Field) -> Self {
        Self {
            instrument: binding.instrument,
            listing: binding.listing,
            source: binding.source,
            field,
        }
    }

    pub fn selector(self) -> wire::Selector {
        let (field, timeframe) = self.field.wire();
        wire::Selector {
            instrument: id(self.instrument),
            listing: self.listing.map_or_else(Bytes::new, id),
            provider: id(self.source.provider),
            dataset: id(self.source.dataset),
            stream: self.source.stream,
            field,
            timeframe,
        }
    }

    pub(crate) fn parse(s: &wire::Selector) -> Result<Self> {
        let field = Field::parse(s.field, s.timeframe)
            .ok_or_else(|| anyhow::anyhow!("unsupported selector"))?;
        let instrument = Uuid::from_slice(&s.instrument)?;
        let provider = Uuid::from_slice(&s.provider)?;
        let dataset = Uuid::from_slice(&s.dataset)?;
        ensure!(
            !instrument.is_nil() && !provider.is_nil() && !dataset.is_nil(),
            "nil identity"
        );
        Ok(Self {
            instrument,
            listing: (!s.listing.is_empty())
                .then(|| Uuid::from_slice(&s.listing))
                .transpose()?,
            source: Source {
                provider,
                dataset,
                stream: s.stream,
            },
            field,
        })
    }
}

pub(crate) fn id(value: Uuid) -> Bytes {
    Bytes::copy_from_slice(value.as_bytes())
}

pub fn stamp(value: DateTime<Utc>) -> wire::Stamp {
    wire::Stamp {
        seconds: value.timestamp(),
        nanos: value.timestamp_subsec_nanos(),
    }
}

fn wide(value: i128) -> wire::Wide {
    wire::Wide {
        high: (value >> 64) as i64,
        low: value as u64,
    }
}

pub fn exact_quantity(value: &wire::Wide) -> i128 {
    (i128::from(value.high) << 64) | i128::from(value.low)
}

pub(crate) struct Entry {
    pub binding: Binding,
    pub key: Key,
    pub series: Option<SeriesKey>,
}

impl Entry {
    pub(crate) fn dictionary(&self, slot: u32) -> wire::Dictionary {
        let p = self.binding.precision;
        wire::Dictionary {
            key: slot + 1,
            selector: Some(self.key.selector()),
            price_scale: p.price_scale.into(),
            quantity_scale: p.quantity_scale.into(),
            tick: p.tick,
            step: p.step,
            series: self.series.map(|s| wire::Series {
                method: match s.method {
                    Method::Trades => 1,
                    Method::LastPrice => 2,
                    Method::Index => 3,
                    Method::Reference => 4,
                    Method::ProviderHistory => 5,
                },
                calendar: id(s.calendar),
                calendar_revision: s.calendar_revision,
                specification: id(s.specification),
                session_kind: match s.session_kind {
                    SessionKind::Regular => 1,
                    SessionKind::PreOpen => 2,
                    SessionKind::Auction => 3,
                    SessionKind::Special => 4,
                },
            }),
        }
    }
}

/// Pin one generation while building the routed subset. The gateway then
/// retains the bounded descriptors and a health fence for the installed view.
pub struct Directory {
    pub generation: Uuid,
    pub version: i64,
    deadline: Instant,
    catalog: Option<(Arc<CatalogStore>, Duration)>,
    pub(crate) by_key: HashMap<Key, u32>,
    pub(crate) entries: Vec<Entry>,
}

impl Directory {
    pub(crate) fn is_synthetic(&self) -> bool {
        self.catalog.is_none()
    }
    pub fn from_catalog(
        store: Arc<CatalogStore>,
        age: Duration,
        routes: impl IntoIterator<Item = (Binding, Field, Option<SeriesKey>)>,
    ) -> Result<Self> {
        let catalog = store
            .acquire_fresh(age)
            .map_err(|_| anyhow::anyhow!("catalog unavailable"))?;
        let deadline = catalog
            .version()
            .usable_until(age)
            .ok_or_else(|| anyhow::anyhow!("invalid catalog deadline"))?;
        Self::build(
            catalog.generation(),
            catalog.version().publication,
            deadline,
            Some((&catalog, &store, age)),
            routes,
        )
    }

    pub fn synthetic(
        generation: Uuid,
        lifetime: Duration,
        routes: impl IntoIterator<Item = (Binding, Field, Option<SeriesKey>)>,
    ) -> Result<Self> {
        Self::synthetic_version(generation, 1, lifetime, routes)
    }

    /// Isolated feeds backed by an explicitly versioned fixture catalog.
    pub fn synthetic_version(
        generation: Uuid,
        version: i64,
        lifetime: Duration,
        routes: impl IntoIterator<Item = (Binding, Field, Option<SeriesKey>)>,
    ) -> Result<Self> {
        let deadline = Instant::now()
            .checked_add(lifetime)
            .ok_or_else(|| anyhow::anyhow!("invalid catalog lifetime"))?;
        Self::build(generation, version, deadline, None, routes)
    }

    fn build(
        generation: Uuid,
        version: i64,
        mut deadline: Instant,
        catalog: Option<(&Catalog, &Arc<CatalogStore>, Duration)>,
        routes: impl IntoIterator<Item = (Binding, Field, Option<SeriesKey>)>,
    ) -> Result<Self> {
        ensure!(
            !generation.is_nil() && version >= 0,
            "invalid catalog edition"
        );
        let mut entries = Vec::new();
        let mut by_key = HashMap::new();
        let now = Utc::now();
        let steady_now = Instant::now();
        for (binding, field, series) in routes {
            let key = Key::new(binding, field);
            ensure!(
                entries.len() < 100_000
                    && binding.catalog_generation == generation
                    && binding.catalog_version == version
                    && binding.precision.price_scale <= 18
                    && binding.precision.quantity_scale <= 18
                    && binding.precision.tick > 0
                    && binding.precision.step > 0
                    && !binding.instrument.is_nil()
                    && !binding.source.provider.is_nil()
                    && !binding.source.dataset.is_nil()
                    && binding.valid_from.is_none_or(|from| from <= now),
                "invalid route"
            );
            if let Some(until) = binding.valid_until {
                let left = (until - now).to_std()?;
                deadline = deadline.min(
                    steady_now
                        .checked_add(left)
                        .ok_or_else(|| anyhow::anyhow!("invalid route deadline"))?,
                );
            }
            if let Some((catalog, _, _)) = catalog {
                ensure!(
                    catalog.instrument(binding.instrument).is_some(),
                    "unknown canonical instrument"
                );
                if let Some(listing) = binding.listing {
                    ensure!(
                        catalog
                            .listing_instrument(listing)
                            .is_some_and(|i| i.id == binding.instrument)
                            && catalog
                                .listing(listing)
                                .is_some_and(|l| l.status == ListingStatus::Active),
                        "invalid listing"
                    );
                    let terms = catalog
                        .listing_terms(listing)
                        .ok_or_else(|| anyhow::anyhow!("missing listing precision"))?;
                    let precision = crate::market_data::Precision::new(
                        terms.price_scale.try_into()?,
                        terms.quantity_scale.try_into()?,
                        terms.price_tick.to_plain_string().parse()?,
                        terms.quantity_step.to_plain_string().parse()?,
                    )?;
                    ensure!(precision == binding.precision, "listing precision changed");
                }
            } else {
                ensure!(
                    binding.source == crate::market_data::synthetic::SOURCE,
                    "synthetic source required"
                );
            }
            match (field, series) {
                (Field::Candles(frame), Some(series)) => ensure!(
                    (Timeframe::STANDARD.contains(&frame) || frame == Timeframe::Yearly)
                        && series.source == key.source
                        && series.instrument == key.instrument
                        && series.listing == key.listing
                        && series.price_scale == binding.precision.price_scale
                        && series.quantity_scale == binding.precision.quantity_scale
                        && !series.calendar.is_nil()
                        && !series.specification.is_nil(),
                    "candle scope mismatch"
                ),
                (Field::Candles(_), None) | (_, Some(_)) => {
                    anyhow::bail!("missing or unexpected series metadata")
                }
                _ => (),
            }
            let slot = entries.len() as u32;
            ensure!(by_key.insert(key, slot).is_none(), "duplicate route");
            entries.push(Entry {
                binding,
                key,
                series,
            });
        }
        ensure!(
            !entries.is_empty() && deadline > steady_now,
            "catalog has no usable routes"
        );
        Ok(Self {
            generation,
            version,
            deadline,
            catalog: catalog.map(|(_, store, age)| (Arc::clone(store), age)),
            by_key,
            entries,
        })
    }

    pub(crate) fn valid(&self, now: Instant) -> bool {
        now < self.deadline
            && self.catalog.as_ref().is_none_or(|(store, age)| {
                store
                    .acquire_fresh(*age)
                    .is_ok_and(|v| v.generation() == self.generation)
            })
    }
}

pub enum Update {
    Quote(Binding, Quote),
    QuoteWithTradeTime(Binding, Quote, DateTime<Utc>),
    Statistics(Binding, Quote),
    Depth(Binding, BookView),
    DepthChanges(Binding, Vec<Change>, BookView),
    Trade {
        binding: Binding,
        price: i64,
        quantity: i64,
        sequence: Option<u64>,
        times: Times,
        trading_date: chrono::NaiveDate,
    },
    Candle {
        generation: Uuid,
        notice: Notice,
        frame: Timeframe,
    },
    ProvisionalCandle {
        generation: Uuid,
        notice: Notice,
        frame: Timeframe,
        provenance: CandleProvenance,
        history_revision: Option<Uuid>,
    },
    Status {
        binding: Binding,
        field: Field,
        reason: StatusCode,
    },
}

#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CandleProvenance {
    ProviderImage = 1,
    ObservedPrice = 2,
    ProviderImagePartial = 3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum StatusCode {
    UpstreamGap = 1,
    UpstreamStale = 2,
    UpstreamReset = 3,
    ClientOverflow = 4,
    CatalogChanged = 5,
    EntitlementEnded = 6,
    IngressGap = 7,
    Shutdown = 8,
    Unauthorized = 9,
    Malformed = 10,
    Unsupported = 11,
    InvalidRevision = 12,
    SnapshotLimit = 13,
}

pub(crate) struct Projection {
    pub slot: u32,
    pub data: Data,
    pub snapshot: Option<Data>,
    pub replaceable: bool,
    pub candle_start: Option<DateTime<Utc>>,
    pub candle_revision: Option<u64>,
}

impl Projection {
    pub fn new(directory: &Directory, update: Update) -> Result<Option<Self>> {
        let (key, binding, series) = match &update {
            Update::Quote(b, _) | Update::QuoteWithTradeTime(b, _, _) => {
                (Key::new(*b, Field::Quote), Some(b), None)
            }
            Update::Statistics(b, _) => (Key::new(*b, Field::Statistics), Some(b), None),
            Update::Depth(b, _) | Update::DepthChanges(b, _, _) => {
                (Key::new(*b, Field::Depth), Some(b), None)
            }
            Update::Trade { binding, .. } => {
                (Key::new(*binding, Field::Trades), Some(binding), None)
            }
            Update::Status { binding, field, .. } => {
                (Key::new(*binding, *field), Some(binding), None)
            }
            Update::Candle {
                generation,
                notice,
                frame,
            }
            | Update::ProvisionalCandle {
                generation,
                notice,
                frame,
                ..
            } => {
                ensure!(
                    *generation == directory.generation,
                    "candle generation mismatch"
                );
                let series = match notice {
                    Notice::Active(k, _) | Notice::Completed(k, _) | Notice::Corrected(k, _, _) => {
                        ensure!(k.frame == *frame, "candle timeframe mismatch");
                        k.series
                    }
                    Notice::Reset(s) | Notice::Gap(s, _) | Notice::Stale(s) => *s,
                };
                (
                    Key {
                        instrument: series.instrument,
                        listing: series.listing,
                        source: series.source,
                        field: Field::Candles(*frame),
                    },
                    None,
                    Some(series),
                )
            }
        };
        let Some(&slot) = directory.by_key.get(&key) else {
            return Ok(None);
        };
        let entry = &directory.entries[slot as usize];
        ensure!(
            binding.is_none_or(|b| *b == entry.binding)
                && series.is_none_or(|s| Some(s) == entry.series),
            "obsolete route"
        );
        let mut projection = Self {
            slot,
            data: Data::Status(status(StatusCode::UpstreamStale, None)),
            snapshot: None,
            replaceable: false,
            candle_start: None,
            candle_revision: None,
        };
        let last_trade_at = match &update {
            Update::QuoteWithTradeTime(_, _, time) => Some(stamp(*time)),
            _ => None,
        };
        let provenance = match &update {
            Update::ProvisionalCandle { provenance, .. } => *provenance as u32,
            _ => 0,
        };
        let history_revision = match &update {
            Update::ProvisionalCandle {
                history_revision, ..
            } => *history_revision,
            _ => None,
        };
        projection.data = match update {
            Update::Quote(b, q)
            | Update::QuoteWithTradeTime(b, q, _)
            | Update::Statistics(b, q) => {
                ensure!(
                    q.source == b.source
                        && q.instrument == b.instrument
                        && q.listing == b.listing
                        && q.catalog_version == b.catalog_version
                        && q.precision == b.precision,
                    "quote binding mismatch"
                );
                projection.replaceable =
                    matches!(q.freshness, Freshness::Current | Freshness::Empty);
                let (exchange, provider, received) = times(q.times);
                if key.field == Field::Statistics {
                    let stats = crate::analytics::MarketStats::from_quote(q);
                    Data::Statistics(wire::Statistics {
                        open: stats.open,
                        high: stats.high,
                        low: stats.low,
                        previous_close: stats.previous_close,
                        volume: stats.volume,
                        change: stats.change.map(wide),
                        ratio_denominator: stats.change_ratio.map(|(_, d)| d),
                        fresh: stats.fresh,
                        received,
                    })
                } else {
                    Data::Quote(wire::Quote {
                        last: q.last_price,
                        bid: q.bid.map(level),
                        ask: q.ask.map(level),
                        volume: q.volume,
                        last_fresh: q.last_price_fresh,
                        best_fresh: q.best_fresh,
                        book_synchronized: q.book_synchronized,
                        trading_day: q.trading_date.map(|d| d.num_days_from_ce()),
                        session: q.session.map(u32::from),
                        exchange,
                        provider,
                        received,
                        last_trade_at,
                        freshness: match q.freshness {
                            Freshness::Empty => 1,
                            Freshness::Current => 2,
                            Freshness::Stale => 3,
                            Freshness::RecoveryRequired => 4,
                        },
                        status: q.status.map(|s| match s {
                            TradingStatus::PreOpen => 1,
                            TradingStatus::Open => 2,
                            TradingStatus::Halted => 3,
                            TradingStatus::Closed => 4,
                        }),
                    })
                }
            }
            Update::Depth(_, image) => {
                validate_book(&image)?;
                Data::Book(book(image))
            }
            Update::DepthChanges(_, changes, image) => {
                ensure!(
                    (1..=crate::market_data::MAX_CHANGES).contains(&changes.len()),
                    "depth delta size"
                );
                validate_book(&image)?;
                ensure!(
                    image.kind == DepthKind::Full && changes.iter().all(|c| c.level.quantity >= 0),
                    "invalid depth delta"
                );
                projection.snapshot = Some(Data::Book(book(image)));
                Data::Book(wire::Book {
                    mode: 0,
                    bids: vec![],
                    asks: vec![],
                    changes: changes
                        .into_iter()
                        .map(|c| wire::Change {
                            ask: matches!(c.side, Side::Ask),
                            level: Some(level(c.level)),
                        })
                        .collect(),
                })
            }
            Update::Trade {
                price,
                quantity,
                sequence,
                times: at,
                trading_date,
                ..
            } => {
                ensure!(quantity > 0, "invalid trade quantity");
                let (exchange, provider, received) = times(Some(at));
                Data::Trade(wire::Trade {
                    price,
                    quantity,
                    source_sequence: sequence,
                    exchange,
                    provider,
                    received,
                    trading_day: trading_date.num_days_from_ce(),
                })
            }
            Update::Candle { notice, .. } | Update::ProvisionalCandle { notice, .. } => {
                match notice {
                    Notice::Active(k, c) | Notice::Completed(k, c) => {
                        validate_candle(c, k.start, c.revision)?;
                        projection.candle_start = Some(k.start);
                        projection.candle_revision = Some(c.revision);
                        if matches!(notice, Notice::Active(..)) {
                            projection.replaceable = true;
                            Data::Active(candle(c, provenance, history_revision))
                        } else {
                            Data::Completed(candle(c, provenance, history_revision))
                        }
                    }
                    Notice::Corrected(k, c, revision) => {
                        ensure!(revision > 0, "missing revision");
                        if let Some(c) = c {
                            validate_candle(c, k.start, revision)?;
                        }
                        projection.candle_start = Some(k.start);
                        projection.candle_revision = Some(revision);
                        Data::Correction(wire::Revision {
                            start: Some(stamp(k.start)),
                            revision,
                            candle: c.map(|c| candle(c, provenance, history_revision)),
                        })
                    }
                    Notice::Gap(_, gap) => Data::Status(status(StatusCode::UpstreamGap, Some(gap))),
                    Notice::Reset(_) => Data::Status(status(StatusCode::UpstreamReset, None)),
                    Notice::Stale(_) => Data::Status(status(StatusCode::UpstreamStale, None)),
                }
            }
            Update::Status { reason, .. } => Data::Status(status(reason, None)),
        };
        Ok(Some(projection))
    }
}

fn validate_book(book: &BookView) -> Result<()> {
    let max = match book.kind {
        DepthKind::Full => crate::market_data::MAX_DEPTH,
        DepthKind::Top(n) => usize::from(n),
    };
    ensure!(
        (1..=crate::market_data::MAX_DEPTH).contains(&max)
            && book.bids.len() <= max
            && book.asks.len() <= max
            && book.bids.iter().chain(&book.asks).all(|l| l.quantity > 0)
            && book
                .bids
                .windows(2)
                .all(|pair| pair[0].price > pair[1].price)
            && book
                .asks
                .windows(2)
                .all(|pair| pair[0].price < pair[1].price)
            && book
                .bids
                .first()
                .zip(book.asks.first())
                .is_none_or(|(b, a)| b.price < a.price),
        "invalid book"
    );
    Ok(())
}

fn validate_candle(c: Candle, start: DateTime<Utc>, revision: u64) -> Result<()> {
    ensure!(
        c.interval.start == start
            && c.interval.end > start
            && c.revision == revision
            && revision > 0
            && c.prices.low <= c.prices.open.min(c.prices.close)
            && c.prices.high >= c.prices.open.max(c.prices.close)
            && c.volume.confirmed.is_none_or(|q| q >= 0)
            && c.trade_count.is_none_or(|n| n <= c.observations),
        "invalid candle"
    );
    Ok(())
}

fn candle(c: Candle, provenance: u32, history_revision: Option<Uuid>) -> wire::Candlestick {
    let time = match c.quality.time {
        TimeQuality::Exchange => 1,
        TimeQuality::Provider => 2,
        TimeQuality::Reception => 3,
    };
    wire::Candlestick {
        history_revision: history_revision
            .map(|id| Bytes::copy_from_slice(id.as_bytes()))
            .unwrap_or_default(),
        start: Some(stamp(c.interval.start)),
        end: Some(stamp(c.interval.end)),
        trading_day: c.interval.trading_date.num_days_from_ce(),
        session: c.interval.session,
        clipped: c.interval.clipped,
        calendar_complete: c.interval.calendar_complete,
        open: c.prices.open,
        high: c.prices.high,
        low: c.prices.low,
        close: c.prices.close,
        volume: c.volume.confirmed.map(wide),
        volume_complete: c.volume.complete,
        observations: c.observations,
        trades: c.trade_count,
        revision: c.revision,
        phase: match c.phase {
            Phase::Active => 1,
            Phase::Provisional => 2,
            Phase::Final => 3,
        },
        quality: time
            | (u32::from(c.quality.complete) << 2)
            | (u32::from(c.quality.corrected) << 3)
            | (u32::from(c.quality.unresolved) << 4)
            | (provenance << 5),
    }
}

pub(crate) fn status(reason: StatusCode, gap: Option<Gap>) -> wire::Status {
    wire::Status {
        code: reason as u32,
        from: gap.map(|g| stamp(g.from)),
        until: gap.map(|g| stamp(g.until)),
        detail: gap.map_or(0, |g| match g.kind {
            GapKind::Disconnected => 1,
            GapKind::InvalidState => 2,
            GapKind::Unavailable => 3,
            GapKind::InputLoss => 4,
            GapKind::UnattributedVolume => 5,
            GapKind::Unresolved => 6,
        }),
    }
}

fn level(l: Level) -> wire::Level {
    wire::Level {
        price: l.price,
        quantity: l.quantity,
    }
}

fn book(image: BookView) -> wire::Book {
    wire::Book {
        mode: match image.kind {
            DepthKind::Full => 1,
            DepthKind::Top(n) => u32::from(n) + 1,
        },
        bids: image.bids.into_iter().map(level).collect(),
        asks: image.asks.into_iter().map(level).collect(),
        changes: vec![],
    }
}

fn times(
    at: Option<Times>,
) -> (
    Option<wire::Stamp>,
    Option<wire::Stamp>,
    Option<wire::Stamp>,
) {
    at.map_or((None, None, None), |t| {
        (
            t.exchange.map(stamp),
            t.provider.map(stamp),
            Some(stamp(t.received_utc)),
        )
    })
}

pub(crate) fn trade(binding: Binding, event: &Event<'_>) -> Option<Update> {
    let Observation::Trade { price, size } = event.observation else {
        return None;
    };
    Some(Update::Trade {
        binding,
        price,
        quantity: size,
        sequence: event.sequence,
        times: event.times,
        trading_date: event.trading_date,
    })
}
