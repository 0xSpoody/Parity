use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::runtime::{
    CatalogStore, Kind, ListingStatus, MarketFilter, ProviderPurpose, ProviderRoute, Scope,
};

use super::super::*;
use super::protocol::{Frame as WireFrame, MAX_PACKETS};
use super::{Mode, Packet, Segment};

pub(super) const CAPABILITIES: Capabilities = Capabilities {
    sequences: SequenceMode::Unsequenced,
    depth: DepthMode::Fixed(5),
    trades: false,
    snapshot_recovery: false,
};

/// One approved session date/window for a particular pilot route.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub date: NaiveDate,
    pub opens: DateTime<Utc>,
    pub closes: DateTime<Utc>,
}

impl Window {
    pub fn contains(self, at: DateTime<Utc>) -> bool {
        self.opens <= at && at < self.closes
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub namespace: Uuid,
    pub capability: Uuid,
    pub venue: Option<Uuid>,
    pub segment: Option<Uuid>,
    pub wire_segment: Segment,
    pub window: Window,
}

impl Route {
    pub fn provider_route(&self, provider: Uuid) -> ProviderRoute {
        ProviderRoute {
            provider,
            namespace: self.namespace,
            capability: self.capability,
            purpose: ProviderPurpose::MarketData,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub token: u32,
    pub mode: Mode,
    pub route: usize,
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub series: Option<String>,
    pub reference_price_scale: Option<u8>,
}

impl Selection {
    pub fn resolve(
        &self,
        store: &CatalogStore,
        auth: FeedAuthorization,
        route: &Route,
        age: Duration,
    ) -> Result<(Binding, Instant)> {
        if self.token == 0 || Segment::from_token(self.token)? != route.wire_segment {
            return Err(Fault::Unsupported);
        }
        let token = self.token.to_string();
        let is_index = route.wire_segment == Segment::Index;
        let (scope, market) = match (is_index, route.venue, route.segment) {
            (true, None, None) if self.listing.is_none() => {
                (Scope::Global, MarketFilter::default())
            }
            (false, Some(venue), Some(segment)) if self.listing.is_some() => (
                Scope::Segment(segment),
                MarketFilter {
                    venue: Some(venue),
                    segment: Some(segment),
                },
            ),
            _ => return Err(Fault::Unsupported),
        };
        let request = SubscribeRequest {
            token: &token,
            series: self.series.as_deref(),
            scope,
            market,
        };
        let provider_route = route.provider_route(auth.source().provider);
        let result = if is_index {
            let scale = self.reference_price_scale.ok_or(Fault::Unresolved)?;
            let precision = Precision::new(scale, 0, Decimal::new(1, scale), Decimal::new(1, 0))?;
            bind_catalog_reference(store, auth, provider_route, request, age, precision)?
        } else {
            if self.reference_price_scale.is_some() {
                return Err(Fault::Unsupported);
            }
            bind_catalog(store, auth, provider_route, request, age)?
        };
        if result.0.instrument != self.instrument || result.0.listing != self.listing {
            return Err(Fault::Unresolved);
        }
        let snapshot = store.acquire_fresh(age).map_err(|_| Fault::StaleCatalog)?;
        if snapshot.generation() != result.0.catalog_generation {
            return Err(Fault::StaleCatalog);
        }
        if is_index
            && !snapshot
                .instrument(result.0.instrument)
                .is_some_and(|value| value.kind == Kind::Benchmark)
        {
            return Err(Fault::Unsupported);
        }
        if let Some(listing) = result.0.listing
            && !snapshot
                .listing(listing)
                .is_some_and(|value| value.status == ListingStatus::Active)
        {
            return Err(Fault::Unsupported);
        }
        Ok(result)
    }
}

#[derive(Default)]
pub struct Scratch {
    bids: [Level; 5],
    asks: [Level; 5],
}

impl Scratch {
    pub fn normalize(
        &mut self,
        packet: Packet<'_>,
        key: Subscription,
        terms: Precision,
        window: Window,
        received_utc: DateTime<Utc>,
        received: Instant,
    ) -> Result<Event<'_>> {
        let segment = packet.segment()?;
        let mode = packet.mode();
        let scale = segment.scale();
        let individual_price = |raw| Decimal::new(raw as i128, scale).at(terms.price_scale);
        let amount = |raw| Decimal::new(i128::from(raw), 0).at(terms.quantity_scale);
        let is_index = segment == Segment::Index;
        let strict_price =
            |offset| terms.price(Decimal::new(i128::from(packet.price(offset)), scale));
        let observed_price = |offset| individual_price(packet.price(offset)).map(Some);
        let last = if is_index {
            individual_price(packet.price(4))?
        } else {
            strict_price(4)?
        };
        let mut image = QuoteImage {
            last,
            indicative: is_index,
            volume: None,
            interest: None,
            stats: None,
            details: None,
            depth: None,
        };
        let mut exchange = None;
        if mode != Mode::Ltp {
            let (open, high, low, close) = if is_index {
                (16, 8, 12, 20)
            } else {
                (28, 32, 36, 40)
            };
            image.stats = Some(SessionStats {
                open: observed_price(open)?,
                high: observed_price(high)?,
                low: observed_price(low)?,
                previous_close: observed_price(close)?,
            });
            if is_index {
                if mode == Mode::Full {
                    exchange = timestamp(packet.word(28));
                }
            } else {
                image.volume = Some(amount(packet.word(16))?);
                let mut details = QuoteDetails {
                    last_size: Some(amount(packet.word(8))?),
                    average: Some(Decimal::new(i128::from(packet.price(12)), scale)),
                    total_bid_size: Some(amount(packet.word(20))?),
                    total_ask_size: Some(amount(packet.word(24))?),
                    ..QuoteDetails::default()
                };
                if mode == Mode::Full {
                    exchange = timestamp(packet.word(60));
                    details.last_trade_time = timestamp(packet.word(44));
                    if details.last_trade_time.is_some_and(|time| {
                        time > exchange.unwrap_or(received_utc) + chrono::TimeDelta::seconds(1)
                    }) {
                        return Err(Fault::InvalidTimestamp);
                    }
                    image.interest = Some(amount(packet.word(48))?);
                    details.interest_high = Some(amount(packet.word(52))?);
                    details.interest_low = Some(amount(packet.word(56))?);
                    let mut bids = 0;
                    let mut asks = 0;
                    let mut empty = false;
                    for (i, (quantity, price, orders)) in packet.depth().enumerate() {
                        if i == 5 {
                            empty = false;
                        }
                        if quantity == 0 {
                            if price != 0 || orders != 0 {
                                return Err(Fault::InvalidBook);
                            }
                            empty = true;
                            continue;
                        }
                        if empty {
                            return Err(Fault::InvalidBook);
                        }
                        let level = Level {
                            price: terms.price(Decimal::new(i128::from(price), scale))?,
                            quantity: terms.quantity(Decimal::new(i128::from(quantity), 0))?,
                        };
                        if i < 5 {
                            self.bids[bids] = level;
                            bids += 1;
                        } else {
                            self.asks[asks] = level;
                            asks += 1;
                        }
                    }
                    image.depth = Some((&self.bids[..bids], &self.asks[..asks]));
                }
                image.details = Some(details);
            }
        }
        if !window.contains(received_utc) || exchange.is_some_and(|time| !window.contains(time)) {
            return Err(Fault::InvalidSession);
        }
        Ok(Event {
            subscription: key,
            sequence: None,
            trading_date: window.date,
            times: Times {
                exchange,
                provider: None,
                received_utc,
                received,
                normalized: Instant::now(),
            },
            observation: Observation::QuoteImage(image),
        })
    }
}

fn timestamp(seconds: u32) -> Option<DateTime<Utc>> {
    (seconds != 0).then(|| DateTime::from_timestamp(i64::from(seconds), 0).expect("u32 epoch"))
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Observables {
    pub frames: u64,
    pub heartbeats: u64,
    pub decoded: u64,
    pub applied: u64,
    pub unknown: u64,
    pub old_connection: u64,
    pub awaiting_mode: u64,
    pub malformed: u64,
    pub rejected: u64,
    pub late: u64,
    pub first_observation_us: Option<u64>,
}

struct Active {
    key: Subscription,
    binding: Binding,
    mode: Mode,
    seen_modes: HashSet<Mode>,
    window: Window,
    received: bool,
}

pub struct Lane {
    engine: Engine,
    active: HashMap<u32, Active>,
    retired: HashSet<u32>,
    scratch: Scratch,
    started: Instant,
    diagnostics: Observables,
}

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    pub mode: Mode,
    pub normalize: Duration,
    pub reception_to_apply: Duration,
}

impl Lane {
    pub fn new(
        auth: FeedAuthorization,
        binding: Binding,
        deadline: Instant,
        now: Instant,
    ) -> Result<Self> {
        Ok(Self {
            engine: Engine::new(
                auth,
                binding.catalog_generation,
                binding.catalog_version,
                deadline,
                CAPABILITIES,
                Policy {
                    subscriptions: MAX_PACKETS,
                    books: MAX_PACKETS,
                    ..Policy::default()
                },
                now,
            )?,
            active: HashMap::new(),
            retired: HashSet::new(),
            scratch: Scratch::default(),
            started: now,
            diagnostics: Observables::default(),
        })
    }

    pub fn connection(&self) -> Uuid {
        self.engine.connection()
    }
    pub fn reader(&self) -> Reader {
        self.engine.reader()
    }
    pub fn diagnostics(&self) -> &Observables {
        &self.diagnostics
    }
    pub fn key(&self, token: u32) -> Option<Subscription> {
        self.active.get(&token).map(|slot| slot.key)
    }
    pub fn pending(&self) -> usize {
        self.active.values().filter(|slot| !slot.received).count()
    }
    pub fn stale(&self, now: Instant) -> usize {
        let reader = self.reader();
        self.active
            .values()
            .filter(|slot| {
                reader.quote(slot.key, now).is_none_or(|q| {
                    !q.last_price_fresh
                        || (slot.mode == Mode::Full
                            && slot.binding.listing.is_some()
                            && !q.book_synchronized)
                })
            })
            .count()
    }
    pub fn stop(&mut self) {
        self.engine.stop();
    }
    pub fn disconnect(&mut self) {
        self.engine.disconnect();
    }
    pub fn heartbeat(&mut self, at: Instant) -> Result<()> {
        self.engine.heartbeat(self.connection(), at)
    }
    pub fn poll_timeout(&mut self, at: Instant) -> bool {
        self.engine.poll_timeout(at)
    }
    pub fn verify_catalog(&mut self, generation: Uuid) -> Result<()> {
        self.engine.verify_catalog(generation)
    }

    pub fn add(
        &mut self,
        token: u32,
        binding: Binding,
        mode: Mode,
        window: Window,
        now: Instant,
    ) -> Result<()> {
        if self.active.contains_key(&token) || self.retired.contains(&token) {
            return Err(Fault::Ambiguous);
        }
        if self.active.len() + self.retired.len() >= MAX_PACKETS {
            return Err(Fault::Limit);
        }
        if (Segment::from_token(token)? == Segment::Index) != binding.listing.is_none() {
            return Err(Fault::Unresolved);
        }
        let key = self.engine.subscribe(self.connection(), binding, now)?;
        self.active.insert(
            token,
            Active {
                key,
                binding,
                mode,
                window,
                seen_modes: HashSet::from([mode]),
                received: false,
            },
        );
        Ok(())
    }

    /// Retired dispatch tokens cannot be reused on the same physical socket.
    pub fn remove(&mut self, token: u32) -> Result<()> {
        let slot = self.active.remove(&token).ok_or(Fault::UnknownIdentifier)?;
        self.engine.unsubscribe(slot.key)?;
        self.retired.insert(token);
        Ok(())
    }

    pub fn set_mode(&mut self, token: u32, mode: Mode, now: Instant) -> Result<()> {
        let slot = self
            .active
            .get_mut(&token)
            .ok_or(Fault::UnknownIdentifier)?;
        if slot.mode == mode {
            return Ok(());
        }
        if slot.seen_modes.contains(&mode) {
            return Err(Fault::StaleSubscription);
        }
        self.engine.unsubscribe(slot.key)?;
        let result = self
            .engine
            .subscribe(self.engine.connection(), slot.binding, now);
        match result {
            Ok(key) => {
                slot.key = key;
                slot.mode = mode;
                slot.seen_modes.insert(mode);
                slot.received = false;
                Ok(())
            }
            Err(error) => {
                self.disconnect();
                Err(error)
            }
        }
    }

    pub fn receive(
        &mut self,
        conn: Uuid,
        bytes: &[u8],
        utc: DateTime<Utc>,
        received: Instant,
        consumer: &mut impl Consumer,
        mut timing: impl FnMut(Timing),
    ) -> Result<()> {
        if conn != self.connection() {
            self.diagnostics.old_connection += 1;
            return Err(Fault::StaleConnection);
        }
        self.diagnostics.frames += 1;
        let frame = WireFrame::decode(bytes).inspect_err(|_| self.diagnostics.malformed += 1);
        let result = match frame {
            Ok(WireFrame::Heartbeat) => {
                self.diagnostics.heartbeats += 1;
                self.heartbeat(received)
            }
            Ok(WireFrame::Packets(packets)) => {
                self.apply_packets(packets, utc, received, consumer, &mut timing)
            }
            Err(error) => Err(error),
        };
        if result.is_err() {
            self.disconnect();
        }
        result
    }

    fn apply_packets<'a>(
        &mut self,
        packets: impl Iterator<Item = Packet<'a>>,
        utc: DateTime<Utc>,
        received: Instant,
        consumer: &mut impl Consumer,
        timing: &mut impl FnMut(Timing),
    ) -> Result<()> {
        self.heartbeat(received)?;
        for packet in packets {
            packet
                .segment()
                .inspect_err(|_| self.diagnostics.malformed += 1)?;
            self.diagnostics.decoded += 1;
            let Some(slot) = self.active.get_mut(&packet.token()) else {
                if !self.retired.contains(&packet.token()) {
                    self.diagnostics.unknown += 1;
                }
                continue;
            };
            let mode = packet.mode();
            if slot.mode != mode {
                self.diagnostics.awaiting_mode += 1;
                continue;
            }
            let mark = Instant::now();
            let event = self
                .scratch
                .normalize(
                    packet,
                    slot.key,
                    slot.binding.precision,
                    slot.window,
                    utc,
                    received,
                )
                .inspect_err(|_| self.diagnostics.rejected += 1)?;
            let normalize = event.times.normalized.saturating_duration_since(mark);
            match self.engine.apply(event, consumer) {
                Ok(applied) => {
                    slot.received = true;
                    self.diagnostics.applied += 1;
                    self.diagnostics
                        .first_observation_us
                        .get_or_insert_with(|| {
                            applied.saturating_duration_since(self.started).as_micros() as u64
                        });
                    timing(Timing {
                        mode,
                        normalize,
                        reception_to_apply: applied.saturating_duration_since(received),
                    });
                }
                Err(Fault::OutOfOrder) => self.diagnostics.late += 1,
                Err(error) => {
                    self.diagnostics.rejected += 1;
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}
