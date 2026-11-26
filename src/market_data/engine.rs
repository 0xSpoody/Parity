use std::{
    collections::HashMap,
    mem::size_of,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use serde::Serialize;
use uuid::Uuid;

use super::{
    book::{active, uncrossed},
    *,
};

const SHARDS: usize = 64;

#[derive(Debug, Clone, Copy)]
pub struct Policy {
    pub subscriptions: usize,
    pub books: usize,
    pub quote_age: Duration,
    pub source_age: Duration,
    pub future_skew: Duration,
    pub heartbeat_timeout: Duration,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            subscriptions: MAX_SUBSCRIPTIONS,
            books: 16_384,
            quote_age: Duration::from_secs(5),
            source_age: Duration::from_secs(30),
            future_skew: Duration::from_secs(1),
            heartbeat_timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Default, Serialize)]
pub struct Metrics {
    pub applied: u64,
    pub duplicates: u64,
    pub out_of_order: u64,
    pub sequence_gaps: u64,
    pub invalid: u64,
    pub unknown_subscriptions: u64,
    pub old_generations: u64,
    pub stale_catalog: u64,
    pub recoveries: u64,
    pub recovery_us: Option<u64>,
    pub reconnects: u64,
    pub heartbeat_timeouts: u64,
    pub downstream_loss: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct Health {
    pub connection: Uuid,
    pub status: ConnectionStatus,
    pub market: Option<TradingStatus>,
    pub subscriptions: usize,
    pub catalog_version: i64,
    /// Surviving book recovery does not repair a lost trade stream.
    pub continuity_lost: bool,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct StateFootprint {
    pub slot_bytes: usize,
    pub allocated_slots: usize,
    pub active_books: usize,
    pub approximate_bytes: usize,
}

struct Entry {
    revision: u64,
    connection: Uuid,
    quote: Quote,
    book: Option<Box<BookView>>,
    quote_details: Option<Box<QuoteDetails>>,
    state_epoch: u64,
    last_received: Option<Instant>,
    last_image_exchange: Option<Box<chrono::DateTime<chrono::Utc>>>,
    best_received: Option<Instant>,
    book_received: Option<Instant>,
}

impl Entry {
    fn new(binding: Binding, revision: u64, state_epoch: u64, connection: Uuid) -> Self {
        Self {
            revision,
            connection,
            state_epoch,
            last_received: None,
            last_image_exchange: None,
            best_received: None,
            book_received: None,
            book: None,
            quote_details: None,
            quote: Quote {
                source: binding.source,
                instrument: binding.instrument,
                listing: binding.listing,
                catalog_version: binding.catalog_version,
                precision: binding.precision,
                trading_date: None,
                session: None,
                last_price: None,
                last_price_fresh: false,
                bid: None,
                ask: None,
                best_fresh: false,
                volume: None,
                open_interest: None,
                statistics: SessionStats::default(),
                status: None,
                times: None,
                applied: None,
                freshness: Freshness::Empty,
                book_synchronized: false,
            },
        }
    }
}

#[derive(Default)]
struct Seq {
    last: Option<u64>,
    gap: bool,
}

impl Seq {
    fn next(&mut self, mode: SequenceMode, sequence: Option<u64>) -> Result<bool> {
        match (mode, sequence) {
            (SequenceMode::Unsequenced, None) => Ok(false),
            (SequenceMode::Unsequenced, Some(_)) | (_, None) => Err(Fault::InvalidSequence),
            (_, Some(next)) => {
                if let Some(last) = self.last {
                    if next == last {
                        return Err(Fault::Duplicate);
                    }
                    if next < last {
                        return Err(Fault::OutOfOrder);
                    }
                    self.last = Some(next);
                    if next != last + 1 {
                        self.gap = true;
                        return Ok(true);
                    }
                } else {
                    self.last = Some(next);
                }
                Ok(false)
            }
        }
    }
}

struct Slot {
    binding: Binding,
    revision: u64,
    sequence: Seq,
    recovery_since: Option<Instant>,
}

struct Shared {
    state: [RwLock<Vec<Option<Entry>>>; SHARDS],
    health: RwLock<Health>,
    epoch: AtomicU64,
    connected: AtomicBool,
    unusable: AtomicBool,
    expires: Instant,
    quote_age: Duration,
}

#[derive(Clone)]
pub struct Reader {
    shared: Arc<Shared>,
}

impl Reader {
    pub fn health(&self) -> Health {
        let mut health = *self.shared.health.read().expect("market health lock");
        if self.shared.unusable.load(Ordering::Acquire) || Instant::now() >= self.shared.expires {
            if health.status != ConnectionStatus::Stopped {
                health.status = ConnectionStatus::Disconnected;
            }
            health.continuity_lost = true;
        }
        health
    }
    pub fn quote(&self, key: Subscription, now: Instant) -> Option<Quote> {
        self.read_quote(key, now, false).map(|(quote, _)| quote)
    }
    pub fn quote_details(
        &self,
        key: Subscription,
        now: Instant,
    ) -> Option<(Quote, Option<QuoteDetails>)> {
        self.read_quote(key, now, true)
    }
    fn read_quote(
        &self,
        key: Subscription,
        now: Instant,
        details: bool,
    ) -> Option<(Quote, Option<QuoteDetails>)> {
        let (shard, index) = split(key.slot);
        let state = self.shared.state[shard].read().expect("market shard");
        let entry = state
            .get(index)?
            .as_ref()
            .filter(|v| v.revision == key.revision && v.connection == key.connection)?;
        let mut q = entry.quote;
        if !self.shared.connected.load(Ordering::Acquire)
            || self.shared.unusable.load(Ordering::Acquire)
            || now >= self.shared.expires
        {
            q.freshness = Freshness::Stale;
        } else if entry.state_epoch != self.shared.epoch.load(Ordering::Acquire)
            || q.freshness == Freshness::RecoveryRequired
        {
            q.freshness = Freshness::RecoveryRequired;
        } else if q
            .times
            .is_some_and(|t| now.saturating_duration_since(t.received) >= self.shared.quote_age)
        {
            q.freshness = Freshness::Stale;
        }
        let recent = |received: Option<Instant>| {
            received.is_some_and(|t| now.saturating_duration_since(t) < self.shared.quote_age)
        };
        q.book_synchronized &= q.freshness == Freshness::Current && recent(entry.book_received);
        q.last_price_fresh = q.freshness == Freshness::Current && recent(entry.last_received);
        q.best_fresh = q.freshness == Freshness::Current && recent(entry.best_received);
        Some((
            q,
            if details {
                entry.quote_details.as_deref().copied()
            } else {
                None
            },
        ))
    }
    pub fn book(&self, key: Subscription, now: Instant) -> Option<BookView> {
        let (shard, index) = split(key.slot);
        let state = self.shared.state[shard].read().expect("market shard");
        let entry = state
            .get(index)?
            .as_ref()
            .filter(|e| e.revision == key.revision && e.connection == key.connection)?;
        if entry.state_epoch != self.shared.epoch.load(Ordering::Acquire)
            || entry.quote.freshness != Freshness::Current
            || !entry.quote.book_synchronized
            || entry
                .book_received
                .is_none_or(|t| now.saturating_duration_since(t) >= self.shared.quote_age)
            || self.shared.unusable.load(Ordering::Acquire)
            || !self.shared.connected.load(Ordering::Acquire)
            || now >= self.shared.expires
        {
            return None;
        }
        entry.book.as_deref().cloned()
    }
}

pub struct Engine {
    source: Source,
    generation: Uuid,
    catalog_version: i64,
    connection: Uuid,
    catalog_revoked: bool,
    policy: Policy,
    capabilities: Capabilities,
    shared: Arc<Shared>,
    slots: Vec<Option<Slot>>,
    vacant: Vec<u32>,
    targets: HashMap<(Uuid, Option<Uuid>), u32>,
    revision: u64,
    stream_sequence: Seq,
    stream_recovery_at: Option<Instant>,
    books: usize,
    heartbeat: Instant,
    metrics: Metrics,
}

pub(crate) fn split(slot: u32) -> (usize, usize) {
    (slot as usize % SHARDS, slot as usize / SHARDS)
}

impl Engine {
    pub fn new(
        authorization: FeedAuthorization,
        catalog_generation: Uuid,
        catalog_version: i64,
        expires: Instant,
        capabilities: Capabilities,
        policy: Policy,
        now: Instant,
    ) -> Result<Self> {
        let source = authorization.source();
        if catalog_generation.is_nil() || catalog_version < 0 || expires <= now {
            return Err(Fault::StaleCatalog);
        }
        if policy.subscriptions == 0
            || policy.subscriptions > MAX_SUBSCRIPTIONS
            || policy.books > MAX_SUBSCRIPTIONS
            || policy.heartbeat_timeout.is_zero()
            || policy.quote_age.is_zero()
            || matches!(capabilities.depth, DepthMode::Fixed(0 | 65..=u8::MAX))
            || (matches!(capabilities.depth, DepthMode::Full { updates: true })
                && capabilities.sequences == SequenceMode::Unsequenced)
        {
            return Err(Fault::Limit);
        }
        let connection = Uuid::new_v4();
        let shared = Arc::new(Shared {
            state: std::array::from_fn(|_| RwLock::new(Vec::new())),
            health: RwLock::new(Health {
                connection,
                status: ConnectionStatus::Connected,
                market: None,
                subscriptions: 0,
                catalog_version,
                continuity_lost: false,
            }),
            epoch: AtomicU64::new(0),
            connected: AtomicBool::new(true),
            unusable: AtomicBool::new(false),
            expires,
            quote_age: policy.quote_age,
        });
        Ok(Self {
            source,
            generation: catalog_generation,
            catalog_version,
            connection,
            catalog_revoked: false,
            policy,
            capabilities,
            shared,
            slots: Vec::new(),
            vacant: Vec::new(),
            targets: HashMap::new(),
            revision: 0,
            stream_sequence: Seq::default(),
            stream_recovery_at: None,
            books: 0,
            heartbeat: now,
            metrics: Metrics::default(),
        })
    }

    pub fn reader(&self) -> Reader {
        Reader {
            shared: Arc::clone(&self.shared),
        }
    }
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }
    pub fn health(&self) -> Health {
        self.reader().health()
    }
    pub fn connection(&self) -> Uuid {
        self.connection
    }
    pub fn catalog_generation(&self) -> Uuid {
        self.generation
    }
    pub fn capabilities(&self) -> Capabilities {
        self.capabilities
    }
    pub fn recovery_needed(&self, key: Subscription) -> bool {
        self.capabilities.snapshot_recovery
            && self
                .reader()
                .quote(key, Instant::now())
                .is_some_and(|q| q.freshness == Freshness::RecoveryRequired)
    }
    pub fn footprint(&self) -> StateFootprint {
        let mut allocated_slots = 0;
        let mut book_bytes = 0;
        for shard in &self.shared.state {
            let shard = shard.read().expect("market shard");
            allocated_slots += shard.capacity();
            for entry in shard.iter().flatten() {
                book_bytes +=
                    usize::from(entry.quote_details.is_some()) * size_of::<QuoteDetails>();
                if let Some(book) = &entry.book {
                    book_bytes += size_of::<BookView>()
                        + (book.bids.capacity() + book.asks.capacity()) * size_of::<Level>();
                }
            }
        }
        StateFootprint {
            slot_bytes: size_of::<Option<Entry>>(),
            allocated_slots,
            active_books: self.books,
            approximate_bytes: allocated_slots * size_of::<Option<Entry>>()
                + self.slots.capacity() * size_of::<Option<Slot>>()
                + self.vacant.capacity() * size_of::<u32>()
                + self.targets.capacity() * (size_of::<((Uuid, Option<Uuid>), u32)>() + 1)
                + book_bytes,
        }
    }
    pub fn subscribe(
        &mut self,
        handle: Uuid,
        binding: Binding,
        now: Instant,
    ) -> Result<Subscription> {
        self.require_connection(handle, now)?;
        if binding.source != self.source {
            return Err(Fault::AccessDenied);
        }
        if binding.catalog_generation != self.generation
            || binding.catalog_version != self.catalog_version
        {
            return Err(Fault::StaleCatalog);
        }
        if binding.precision.tick <= 0
            || binding.precision.step <= 0
            || binding.precision.price_scale > 18
            || binding.precision.quantity_scale > 18
            || binding.instrument.is_nil()
        {
            return Err(Fault::InvalidNumber);
        }
        let target = (binding.instrument, binding.listing);
        if self.targets.contains_key(&target) {
            return Err(Fault::Ambiguous);
        }
        if self.targets.len() >= self.policy.subscriptions {
            return Err(Fault::Limit);
        }
        self.revision = self.revision.checked_add(1).ok_or(Fault::Limit)?;
        let slot = self.vacant.pop().unwrap_or(self.slots.len() as u32);
        let (shard, index) = split(slot);
        let epoch = self.shared.epoch.load(Ordering::Relaxed);
        let event_slot = Some(Slot {
            binding,
            revision: self.revision,
            sequence: Seq::default(),
            recovery_since: None,
        });
        let mut entry = Entry::new(binding, self.revision, epoch, self.connection);
        if self.stream_sequence.gap {
            entry.quote.freshness = Freshness::RecoveryRequired;
        }
        let mut state = self.shared.state[shard].write().expect("market shard");
        if slot as usize == self.slots.len() {
            self.slots.push(event_slot);
            state.push(Some(entry));
        } else {
            self.slots[slot as usize] = event_slot;
            state[index] = Some(entry);
        }
        self.targets.insert(target, slot);
        self.shared
            .health
            .write()
            .expect("market health lock")
            .subscriptions = self.targets.len();
        Ok(Subscription {
            slot,
            connection: self.connection,
            revision: self.revision,
        })
    }
    pub fn unsubscribe(&mut self, key: Subscription) -> Result<()> {
        self.slot(key)?;
        let removed = self.slots[key.slot as usize]
            .take()
            .expect("checked subscription");
        let (shard, index) = split(key.slot);
        let old = self.shared.state[shard].write().expect("market shard")[index].take();
        self.books -= usize::from(old.is_some_and(|e| e.book.is_some()));
        self.targets
            .remove(&(removed.binding.instrument, removed.binding.listing));
        self.vacant.push(key.slot);
        self.shared
            .health
            .write()
            .expect("market health lock")
            .subscriptions = self.targets.len();
        Ok(())
    }

    fn slot(&self, key: Subscription) -> Result<&Slot> {
        if key.connection != self.connection {
            return Err(Fault::StaleConnection);
        }
        self.slots
            .get(key.slot as usize)
            .and_then(Option::as_ref)
            .filter(|s| s.revision == key.revision)
            .ok_or(Fault::StaleSubscription)
    }
    fn require_connection(&self, connection: Uuid, now: Instant) -> Result<()> {
        if connection != self.connection {
            return Err(Fault::StaleConnection);
        }
        if self.catalog_revoked || now >= self.shared.expires {
            return Err(Fault::StaleCatalog);
        }
        if self.shared.unusable.load(Ordering::Acquire) {
            return Err(Fault::Overload);
        }
        if self.shared.connected.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Fault::Closed)
        }
    }
    pub fn heartbeat(&mut self, connection: Uuid, now: Instant) -> Result<()> {
        self.require_connection(connection, now)?;
        self.heartbeat = self.heartbeat.max(now);
        Ok(())
    }
    pub fn poll_timeout(&mut self, now: Instant) -> bool {
        if self.health().status == ConnectionStatus::Connected
            && now.saturating_duration_since(self.heartbeat) >= self.policy.heartbeat_timeout
        {
            self.metrics.heartbeat_timeouts += 1;
            self.disconnect();
            return true;
        }
        false
    }
    pub fn market_status(
        &mut self,
        connection: Uuid,
        status: TradingStatus,
        now: Instant,
    ) -> Result<()> {
        self.require_connection(connection, now)?;
        self.shared
            .health
            .write()
            .expect("market health lock")
            .market = Some(status);
        Ok(())
    }
    pub fn control(&mut self, connection: Uuid, event: FeedControl, now: Instant) -> Result<()> {
        if connection != self.connection {
            return Err(Fault::StaleConnection);
        }
        match event {
            FeedControl::Heartbeat => self.heartbeat(connection, now),
            FeedControl::MarketStatus(status) => self.market_status(connection, status, now),
            FeedControl::Disconnected => {
                self.disconnect();
                Ok(())
            }
            FeedControl::Reset => {
                self.set_status(ConnectionStatus::Recovering);
                Ok(())
            }
        }
    }
    pub fn disconnect(&mut self) {
        self.set_status(ConnectionStatus::Disconnected);
    }
    pub fn stop(&mut self) {
        self.set_status(ConnectionStatus::Stopped);
    }
    fn set_status(&mut self, status: ConnectionStatus) {
        let mut health = self.shared.health.write().expect("market health lock");
        if health.status == ConnectionStatus::Stopped {
            return;
        }
        self.shared.connected.store(false, Ordering::Release);
        health.status = status;
        health.continuity_lost = true;
    }
    pub fn reconnect(&mut self, now: Instant) -> Result<Uuid> {
        if self.catalog_revoked || now >= self.shared.expires {
            return Err(Fault::StaleCatalog);
        }
        if self
            .shared
            .health
            .read()
            .expect("market health lock")
            .status
            == ConnectionStatus::Stopped
        {
            return Err(Fault::Closed);
        }
        self.shared.connected.store(false, Ordering::Release);
        self.connection = Uuid::new_v4();
        self.stream_sequence = Seq::default();
        self.stream_recovery_at = None;
        self.slots.clear();
        self.vacant.clear();
        self.targets.clear();
        for shard in &self.shared.state {
            shard.write().expect("market shard").clear();
        }
        self.books = 0;
        self.heartbeat = now;
        self.shared.epoch.store(0, Ordering::Release);
        let mut health = self.shared.health.write().expect("market health lock");
        self.shared.unusable.store(false, Ordering::Release);
        *health = Health {
            connection: self.connection,
            status: ConnectionStatus::Connected,
            market: None,
            subscriptions: 0,
            catalog_version: self.catalog_version,
            continuity_lost: false,
        };
        self.shared.connected.store(true, Ordering::Release);
        self.metrics.reconnects += 1;
        Ok(self.connection)
    }
    pub(crate) fn overload_flag(&self) -> OverloadFlag {
        OverloadFlag(Arc::clone(&self.shared), self.connection)
    }
    pub fn verify_catalog(&mut self, generation: Uuid) -> Result<()> {
        if generation != self.generation {
            self.catalog_revoked = true;
            self.disconnect();
        }
        if self.catalog_revoked {
            self.metrics.stale_catalog += 1;
            return Err(Fault::StaleCatalog);
        }
        Ok(())
    }

    pub fn apply(&mut self, event: Event<'_>, consumer: &mut impl Consumer) -> Result<Instant> {
        match self.apply_inner(&event, consumer) {
            Err(fault) => {
                if fault == Fault::InvalidSequence {
                    self.disconnect();
                }
                match fault {
                    Fault::Duplicate => self.metrics.duplicates += 1,
                    Fault::OutOfOrder => self.metrics.out_of_order += 1,
                    Fault::StaleConnection => self.metrics.old_generations += 1,
                    Fault::StaleSubscription => self.metrics.unknown_subscriptions += 1,
                    Fault::StaleCatalog => self.metrics.stale_catalog += 1,
                    Fault::RecoveryRequired | Fault::Overload | Fault::Closed => (),
                    _ => self.metrics.invalid += 1,
                }
                Err(fault)
            }
            accepted => accepted,
        }
    }

    fn apply_inner(&mut self, event: &Event<'_>, consumer: &mut impl Consumer) -> Result<Instant> {
        let now = Instant::now();
        let key = event.subscription;
        self.require_connection(key.connection, now)?;
        let binding = self.slot(key)?.binding;
        let source_time = event
            .times
            .exchange
            .or(event.times.provider)
            .unwrap_or(event.times.received_utc);
        let sequence = self.capabilities.sequences;
        let slot = self.slots[key.slot as usize]
            .as_mut()
            .expect("checked slot");
        let gap = match sequence {
            SequenceMode::Stream => self.stream_sequence.next(sequence, event.sequence)?,
            _ => slot.sequence.next(sequence, event.sequence)?,
        };
        let (shard, index) = split(key.slot);
        let mut state = self.shared.state[shard].write().expect("market shard");
        let entry = state[index].as_mut().expect("checked market entry");
        if gap {
            self.metrics.sequence_gaps += 1;
            mark_gap(
                &self.shared,
                sequence,
                slot,
                entry,
                &mut self.stream_recovery_at,
                now,
            );
            return Err(Fault::RecoveryRequired);
        }
        let invalid_timing = event.times.normalized < event.times.received
            || event.times.normalized > now
            || [event.times.exchange, event.times.provider]
                .into_iter()
                .flatten()
                .any(|time| {
                    let skew = time - event.times.received_utc;
                    skew.to_std().is_ok_and(|d| d > self.policy.future_skew)
                        || (-skew).to_std().is_ok_and(|d| d > self.policy.source_age)
                });
        if invalid_timing
            || binding.valid_from.is_some_and(|t| source_time < t)
            || binding.valid_until.is_some_and(|t| source_time >= t)
        {
            if sequence != SequenceMode::Unsequenced {
                mark_gap(
                    &self.shared,
                    sequence,
                    slot,
                    entry,
                    &mut self.stream_recovery_at,
                    now,
                );
            }
            return Err(Fault::InvalidTimestamp);
        }
        let epoch = self.shared.epoch.load(Ordering::Acquire);
        let needs_recovery =
            entry.state_epoch != epoch || entry.quote.freshness == Freshness::RecoveryRequired;
        let snapshot = matches!(
            (self.capabilities.depth, event.observation),
            (DepthMode::None, Observation::QuoteSnapshot { .. })
                | (_, Observation::DepthSnapshot { .. })
        ) || matches!(
            (self.capabilities.depth, event.observation),
            (
                DepthMode::Fixed(_),
                Observation::QuoteImage(QuoteImage { depth: Some(_), .. })
            )
        );
        if needs_recovery && (!self.capabilities.snapshot_recovery || !snapshot) {
            return Err(Fault::RecoveryRequired);
        }
        let images = matches!(event.observation, Observation::QuoteImage(_));
        if entry
            .quote
            .trading_date
            .is_some_and(|date| event.trading_date < date)
            || (!needs_recovery
                && entry.quote.times.is_some_and(|previous| {
                    if images {
                        event
                            .times
                            .exchange
                            .zip(entry.last_image_exchange.as_deref())
                            .is_some_and(|(incoming, prior)| incoming < *prior)
                            || event.times.received < previous.received
                    } else {
                        source_time
                            < previous
                                .exchange
                                .or(previous.provider)
                                .unwrap_or(previous.received_utc)
                    }
                }))
        {
            if matches!(
                event.observation,
                Observation::Trade { .. } | Observation::DepthUpdate(_)
            ) && sequence != SequenceMode::Unsequenced
            {
                mark_gap(
                    &self.shared,
                    sequence,
                    slot,
                    entry,
                    &mut self.stream_recovery_at,
                    now,
                );
            }
            return Err(Fault::OutOfOrder);
        }
        let new_day = entry.quote.trading_date != Some(event.trading_date);
        let new_session = if let Observation::Session { number } = event.observation {
            if !new_day && entry.quote.session.is_some_and(|s| number <= s) {
                return Err(Fault::InvalidSession);
            }
            true
        } else {
            false
        };
        let cleared = needs_recovery || new_day || new_session;
        let mut quote = if cleared {
            Entry::new(binding, key.revision, epoch, self.connection).quote
        } else {
            entry.quote
        };
        if !new_day && (needs_recovery || !new_session) {
            quote.session = entry.quote.session;
        }
        let applied = apply_observation(
            &mut quote,
            &mut entry.book,
            event.observation,
            self.capabilities,
            cleared,
            &mut self.books,
            self.policy.books,
        );
        if let Err(error) = applied {
            if error == Fault::RecoveryRequired || sequence != SequenceMode::Unsequenced {
                mark_gap(
                    &self.shared,
                    sequence,
                    slot,
                    entry,
                    &mut self.stream_recovery_at,
                    now,
                );
            }
            return Err(error);
        }
        quote.trading_date = Some(event.trading_date);
        quote.times = Some(event.times);
        quote.freshness = Freshness::Current;
        if cleared {
            entry.last_received = None;
            entry.best_received = None;
            entry.book_received = None;
            entry.quote_details = None;
            entry.last_image_exchange = None;
        }
        if images && let Some(exchange) = event.times.exchange {
            **entry
                .last_image_exchange
                .get_or_insert_with(|| Box::new(exchange)) = exchange;
        }
        if let Observation::QuoteImage(image) = event.observation
            && let Some(details) = image.details
        {
            **entry
                .quote_details
                .get_or_insert_with(|| Box::new(QuoteDetails::default())) = details;
        }
        if matches!(
            event.observation,
            Observation::Trade { .. }
                | Observation::LastPrice(_)
                | Observation::QuoteSnapshot { .. }
                | Observation::QuoteImage(_)
        ) {
            entry.last_received = quote.last_price.map(|_| event.times.received);
        }
        if matches!(
            event.observation,
            Observation::BestBidAsk { .. }
                | Observation::QuoteSnapshot { .. }
                | Observation::DepthSnapshot { .. }
                | Observation::DepthUpdate(_)
                | Observation::QuoteImage(QuoteImage { depth: Some(_), .. })
        ) {
            entry.best_received = Some(event.times.received);
        }
        if matches!(
            event.observation,
            Observation::DepthSnapshot { .. }
                | Observation::DepthUpdate(_)
                | Observation::QuoteImage(QuoteImage { depth: Some(_), .. })
        ) {
            entry.book_received = Some(event.times.received);
        }
        entry.quote = quote;
        entry.state_epoch = epoch;
        let applied = Instant::now();
        entry.quote.applied = Some(applied);
        drop(state);
        self.metrics.applied += 1;
        self.heartbeat = self.heartbeat.max(event.times.received);
        if needs_recovery {
            self.metrics.recoveries += 1;
            self.metrics.recovery_us =
                slot.recovery_since
                    .take()
                    .or(self.stream_recovery_at)
                    .map(|since| {
                        applied
                            .saturating_duration_since(since)
                            .as_micros()
                            .min(u128::from(u64::MAX)) as u64
                    });
        }
        if !consumer.consume(binding, event, applied) {
            self.metrics.downstream_loss += 1;
        }
        Ok(applied)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.shared.connected.store(false, Ordering::Release);
        if let Ok(mut health) = self.shared.health.write() {
            health.status = ConnectionStatus::Stopped;
            health.continuity_lost = true;
        }
    }
}

#[derive(Clone)]
pub(crate) struct OverloadFlag(Arc<Shared>, Uuid);
impl OverloadFlag {
    pub(crate) fn set(&self) {
        let health = self.0.health.read().expect("market health lock");
        if health.connection == self.1 {
            self.0.unusable.store(true, Ordering::Release);
        }
    }
}

fn mark_gap(
    shared: &Shared,
    sequence: SequenceMode,
    slot: &mut Slot,
    entry: &mut Entry,
    stream: &mut Option<Instant>,
    now: Instant,
) {
    shared
        .health
        .write()
        .expect("market health lock")
        .continuity_lost = true;
    if sequence == SequenceMode::Stream {
        shared.epoch.fetch_add(1, Ordering::AcqRel);
        *stream = Some(now);
    } else {
        slot.recovery_since = Some(now);
    }
    entry.quote.freshness = Freshness::RecoveryRequired;
    entry.quote.book_synchronized = false;
}

fn apply_observation(
    q: &mut Quote,
    book: &mut Option<Box<BookView>>,
    observation: Observation<'_>,
    capabilities: Capabilities,
    cleared: bool,
    books: &mut usize,
    book_limit: usize,
) -> Result<()> {
    let precision = q.precision;
    let best = |bid: Option<Level>, ask: Option<Level>| -> Result<()> {
        for level in [bid, ask].into_iter().flatten() {
            active(level, precision)?;
        }
        uncrossed(bid, ask)
    };
    let mut next_book = None;
    match observation {
        Observation::QuoteImage(image) => {
            if image.indicative && (q.listing.is_some() || image.depth.is_some()) {
                return Err(Fault::Unsupported);
            }
            if !image.indicative {
                precision.check_price(image.last)?;
            }
            for quantity in [image.volume, image.interest].into_iter().flatten() {
                if quantity < 0 {
                    return Err(Fault::InvalidNumber);
                }
            }
            if image
                .volume
                .zip(q.volume)
                .is_some_and(|(value, old)| value < old)
            {
                return Err(Fault::InvalidNumber);
            }
            if let Some(details) = image.details {
                for quantity in [
                    details.last_size,
                    details.total_bid_size,
                    details.total_ask_size,
                    details.interest_high,
                    details.interest_low,
                ]
                .into_iter()
                .flatten()
                {
                    if quantity < 0 {
                        return Err(Fault::InvalidNumber);
                    }
                }
                if details
                    .interest_high
                    .zip(details.interest_low)
                    .is_some_and(|(high, low)| high < low)
                {
                    return Err(Fault::InvalidNumber);
                }
            }
            if let Some(stats) = image.stats {
                validate_statistics(stats)?;
                q.statistics = stats;
            }
            if let Some((bids, asks)) = image.depth {
                let DepthMode::Fixed(depth) = capabilities.depth else {
                    return Err(Fault::Unsupported);
                };
                if book.is_none() && *books >= book_limit {
                    return Err(Fault::Limit);
                }
                let kind = DepthKind::Top(depth);
                BookView::validate(kind, bids, asks, precision)?;
                next_book = Some((kind, bids, asks));
                q.bid = bids.first().copied();
                q.ask = asks.first().copied();
                q.book_synchronized = true;
            }
            q.last_price = Some(image.last);
            q.volume = image.volume.or(q.volume);
            q.open_interest = image.interest.or(q.open_interest);
        }
        Observation::Trade { price, size } => {
            if !capabilities.trades {
                return Err(Fault::Unsupported);
            }
            active(
                Level {
                    price,
                    quantity: size,
                },
                precision,
            )?;
            q.last_price = Some(price);
        }
        Observation::LastPrice(price) => q.last_price = Some(precision.check_price(price)?),
        Observation::BestBidAsk { bid, ask } => {
            best(bid, ask)?;
            q.bid = bid;
            q.ask = ask;
        }
        Observation::QuoteSnapshot {
            last,
            bid,
            ask,
            volume,
            interest,
        } => {
            best(bid, ask)?;
            if let Some(price) = last {
                precision.check_price(price)?;
            }
            for size in [volume, interest].into_iter().flatten() {
                precision.check_quantity(size)?;
            }
            if volume.zip(q.volume).is_some_and(|(new, old)| new < old) {
                return Err(Fault::InvalidNumber);
            }
            q.last_price = last;
            q.bid = bid;
            q.ask = ask;
            if volume.is_some() {
                q.volume = volume;
            }
            if interest.is_some() {
                q.open_interest = interest;
            }
        }
        Observation::DepthSnapshot { kind, bids, asks } => {
            let supported = matches!(
                (capabilities.depth, kind),
                (DepthMode::Full { .. }, DepthKind::Full)
            ) || matches!((capabilities.depth,kind),(DepthMode::Fixed(a),DepthKind::Top(b)) if a==b);
            if !supported {
                return Err(Fault::Unsupported);
            }
            if book.is_none() && *books >= book_limit {
                return Err(Fault::Limit);
            }
            BookView::validate(kind, bids, asks, precision)?;
            q.bid = bids.first().copied();
            q.ask = asks.first().copied();
            q.book_synchronized = true;
            next_book = Some((kind, bids, asks));
        }
        Observation::DepthUpdate(changes) => {
            if !matches!(capabilities.depth, DepthMode::Full { updates: true }) {
                return Err(Fault::Unsupported);
            }
            let book = book
                .as_deref_mut()
                .filter(|_| !cleared && q.book_synchronized)
                .ok_or(Fault::RecoveryRequired)?;
            book.update(changes, precision)?;
            q.bid = book.bids.first().copied();
            q.ask = book.asks.first().copied();
        }
        Observation::CumulativeVolume(volume) => {
            if q.volume.is_some_and(|current| volume < current) {
                return Err(Fault::InvalidNumber);
            }
            q.volume = Some(precision.check_quantity(volume)?);
        }
        Observation::OpenInterest(interest) => {
            q.open_interest = Some(precision.check_quantity(interest)?)
        }
        Observation::SessionStats(stats) => {
            for price in [stats.open, stats.high, stats.low, stats.previous_close]
                .into_iter()
                .flatten()
            {
                precision.check_price(price)?;
            }
            validate_statistics(stats)?;
            q.statistics = stats;
        }
        Observation::InstrumentStatus(status) => q.status = Some(status),
        Observation::Session { number } => q.session = Some(number),
    }
    if let Some((kind, bids, asks)) = next_book {
        if book.is_none() {
            *books += 1;
        }
        BookView::replace(book, kind, bids, asks);
    } else if cleared && book.take().is_some() {
        *books -= 1;
    }
    Ok(())
}

fn validate_statistics(stats: SessionStats) -> Result<()> {
    if stats
        .high
        .zip(stats.low)
        .is_some_and(|(high, low)| high < low)
        || stats.open.is_some_and(|open| {
            stats.low.is_some_and(|low| open < low) || stats.high.is_some_and(|high| open > high)
        })
    {
        return Err(Fault::InvalidNumber);
    }
    Ok(())
}
